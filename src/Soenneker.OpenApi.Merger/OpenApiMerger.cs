using Microsoft.Extensions.Logging;
using Microsoft.OpenApi;
using Microsoft.OpenApi.Reader;
using Soenneker.Utils.PooledStringBuilders;
using Soenneker.Git.Util.Abstract;
using Soenneker.OpenApi.Merger.Abstract;
using Soenneker.OpenApi.Merger.Dtos;
using Soenneker.Utils.Directory.Abstract;
using Soenneker.Utils.File.Abstract;
using Soenneker.Utils.MemoryStream.Abstract;
using Soenneker.Utils.Yaml.Abstract;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Soenneker.OpenApi.Merger;

public sealed partial class OpenApiMerger : IOpenApiMerger
{
    private readonly ILogger<OpenApiMerger> _logger;
    private readonly IGitUtil _gitUtil;
    private readonly IDirectoryUtil _directoryUtil;
    private readonly IFileUtil _fileUtil;
    private readonly IMemoryStreamUtil _memoryStreamUtil;
    private readonly IYamlUtil _yamlUtil;
    private static readonly ConditionalWeakTable<OpenApiDocument, OutputVersion> _versions = new();
    private static readonly StringComparer _filePathComparer = OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal;

    public OpenApiMerger(ILogger<OpenApiMerger> logger, IGitUtil gitUtil, IDirectoryUtil directoryUtil, IFileUtil fileUtil,
        IMemoryStreamUtil memoryStreamUtil, IYamlUtil yamlUtil)
    {
        _logger = logger;
        _gitUtil = gitUtil;
        _directoryUtil = directoryUtil;
        _fileUtil = fileUtil;
        _memoryStreamUtil = memoryStreamUtil;
        _yamlUtil = yamlUtil;
    }

    public async ValueTask<OpenApiDocument> MergeOpenApis(IEnumerable<(string prefix, string filePath)> inputs, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(inputs);
        var sources = new List<SourceDocument>();
        foreach ((string prefix, string filePath) in inputs)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ValidatePrefix(prefix);
            ArgumentException.ThrowIfNullOrWhiteSpace(filePath);
            sources.Add(await LoadSource(prefix, filePath, false, cancellationToken).ConfigureAwait(false)
                ?? throw new InvalidOperationException($"'{filePath}' is not an OpenAPI document."));
        }
        return MergeSources(sources, cancellationToken);
    }

    public async ValueTask<OpenApiDocument> MergeSameApi(IEnumerable<string> filePaths, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(filePaths);
        cancellationToken.ThrowIfCancellationRequested();
        SourceDocument? primary = null;
        var supplements = new List<JsonObject>();
        var seen = new HashSet<string>(_filePathComparer);
        foreach (string path in filePaths)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ArgumentException.ThrowIfNullOrWhiteSpace(path);
            if (!seen.Add(Path.GetFullPath(path)))
                throw new InvalidOperationException($"OpenAPI file '{path}' was supplied more than once.");
            SourceDocument source = (await LoadSource(null, path, false, cancellationToken, primary?.Document).ConfigureAwait(false))!;
            if (primary == null)
            {
                primary = source;
                continue;
            }

            JsonObject root = primary.Document;
            JsonObject supplement = source.Document;
            if (Version.Parse(StringValue(root["openapi"])!).Minor != Version.Parse(StringValue(supplement["openapi"])!).Minor)
                throw new InvalidOperationException($"'{path}' must use the same OpenAPI minor version as '{primary.FilePath}'.");

            // Collect shared components before comparing any duplicate operations. Local references can
            // point into the base API or a later supplement, regardless of which file contains the model.
            root["components"] ??= new JsonObject();
            MergeComponents(root, supplement, transfer: true, reuseIdentical: true);
            MergeTags(root, supplement);
            foreach ((string key, JsonNode? value) in supplement)
            {
                if (key is "info" or "openapi" or "paths" or "components" or "webhooks" or "tags") continue;
                if (key is ("security" or "servers" or "jsonSchemaDialect") && !root.ContainsKey(key))
                    throw new InvalidOperationException($"'{path}' cannot change the base API's '{key}' defaults.");
                MergeMetadata(root, key, value, path);
            }
            supplements.Add(supplement);
        }

        if (primary == null) throw new InvalidOperationException("A base OpenAPI document is required.");
        foreach (JsonObject supplement in supplements)
        {
            cancellationToken.ThrowIfCancellationRequested();
            MergePathMap(primary.Document, supplement, "paths", sameApi: true);
            MergePathMap(primary.Document, supplement, "webhooks", sameApi: true);
        }
        return MergeSources([primary], cancellationToken);
    }

    public async ValueTask<OpenApiDocument> MergeDirectory(string directoryPath, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directoryPath);
        cancellationToken.ThrowIfCancellationRequested();
        if (!await _directoryUtil.Exists(directoryPath, cancellationToken).ConfigureAwait(false))
            throw new DirectoryNotFoundException($"OpenAPI directory was not found: {directoryPath}");

        var sources = new List<SourceDocument>();
        foreach (string file in Directory.EnumerateFiles(directoryPath, "*", new EnumerationOptions
                 { RecurseSubdirectories = true, IgnoreInaccessible = false, AttributesToSkip = FileAttributes.ReparsePoint })
                     .Where(IsSupportedFile).OrderBy(static file => file, StringComparer.Ordinal))
        {
            cancellationToken.ThrowIfCancellationRequested();
            SourceDocument? source = await LoadSource(Path.GetFileNameWithoutExtension(file), file, true, cancellationToken).ConfigureAwait(false);
            if (source != null)
                sources.Add(source);
        }
        return MergeSources(sources, cancellationToken);
    }

    public async ValueTask<OpenApiDocument> MergeGitUrl(string gitUrl, string? repositorySubdirectory = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(gitUrl);
        string repositoryDirectory = await _gitUtil.CloneToTempDirectory(gitUrl, cancellationToken: cancellationToken).ConfigureAwait(false);
        string repositoryRoot = Path.TrimEndingDirectorySeparator(Path.GetFullPath(repositoryDirectory));
        string targetDirectory = Path.GetFullPath(Path.Combine(repositoryRoot, repositorySubdirectory ?? ""));
        string relative = Path.GetRelativePath(repositoryRoot, targetDirectory);
        if (Path.IsPathRooted(relative) || relative == ".." || relative.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal))
            throw new InvalidOperationException("The repository subdirectory must remain inside the cloned repository.");
        for (DirectoryInfo? directory = new(targetDirectory); directory != null && !_filePathComparer.Equals(directory.FullName, repositoryRoot); directory = directory.Parent)
            if (directory.Exists && (directory.Attributes & FileAttributes.ReparsePoint) != 0)
                throw new InvalidOperationException("The repository subdirectory must not traverse symbolic links or junctions.");
        return await MergeDirectory(targetDirectory, cancellationToken).ConfigureAwait(false);
    }

    // OpenApiJsonWriter needs a TextWriter. Keep one bounded buffer, never the writer or its culture.
    private static StringBuilder? _serializationBuffer;

    public string ToJson(OpenApiDocument document)
    {
        ArgumentNullException.ThrowIfNull(document);
        StringBuilder buffer = Interlocked.Exchange(ref _serializationBuffer, null) ?? new StringBuilder(4096);
        try
        {
            using var text = new StringWriter(buffer);
            var writer = new OpenApiJsonWriter(text);
            if (_versions.TryGetValue(document, out OutputVersion? version) && version.Is32)
                document.SerializeAsV32(writer);
            else if (version?.Is31 == true)
                document.SerializeAsV31(writer);
            else
                document.SerializeAsV3(writer);
            return EscapeUnescapedJsonControlCharacters(text.ToString());
        }
        finally
        {
            if (buffer.Capacity <= 32_768)
            {
                buffer.Clear();
                Interlocked.CompareExchange(ref _serializationBuffer, buffer, null);
            }
        }
    }

    private async ValueTask<SourceDocument?> LoadSource(string? prefix, string path, bool discovery, CancellationToken cancellationToken,
        JsonObject? primary = null)
    {
        string fullPath = Path.GetFullPath(path);
        if (!await _fileUtil.Exists(fullPath, cancellationToken).ConfigureAwait(false))
            throw new FileNotFoundException($"OpenAPI file was not found: {fullPath}", fullPath);
        string content = await _fileUtil.Read(fullPath, log: false, cancellationToken).ConfigureAwait(false);
        JsonObject? root;
        try
        {
            string json = IsYamlFile(fullPath)
                ? _yamlUtil.YamlToJson(content) ?? throw new InvalidOperationException($"Cannot convert YAML '{fullPath}'.")
                : EscapeUnescapedJsonControlCharacters(content);
            root = JsonNode.Parse(json, documentOptions: new JsonDocumentOptions { AllowDuplicateProperties = false }) as JsonObject;
        }
        catch (Exception ex) when (ex is not OperationCanceledException && discovery && !LooksLikeOpenApi(content))
        {
            _logger.LogDebug(ex, "Skipping non-OpenAPI file {FilePath}.", fullPath);
            return null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw new InvalidOperationException($"Invalid OpenAPI JSON or YAML in '{fullPath}': {ex.Message}", ex);
        }

        if (primary != null && root != null && !root.ContainsKey("swagger"))
        {
            if (!root.ContainsKey("openapi")) root["openapi"] = primary["openapi"]!.DeepClone();
            if (!root.ContainsKey("info")) root["info"] = primary["info"]!.DeepClone();
        }
        if (root == null || (!root.ContainsKey("openapi") && !root.ContainsKey("swagger")))
        {
            if (discovery)
                return null;
            throw new InvalidOperationException($"'{fullPath}' has no OpenAPI version declaration.");
        }
        string? version = StringValue(root["openapi"]);
        if (version == null || !System.Text.RegularExpressions.Regex.IsMatch(version, @"^3\.[012]\.\d+$"))
            throw new InvalidOperationException($"'{fullPath}' must use OpenAPI 3.0, 3.1 or 3.2; unsupported versions cannot be merged without losing semantics.");
        if (root["info"] is not JsonObject info || string.IsNullOrWhiteSpace(StringValue(info["title"])) || string.IsNullOrWhiteSpace(StringValue(info["version"])))
            throw new InvalidOperationException($"'{fullPath}' requires info.title and info.version.");
        // Shared component documents are common inputs to multi-file specifications.
        if (!root.ContainsKey("paths") && root["components"] is JsonObject)
            root["paths"] = new JsonObject();
        if (root["paths"] is not JsonObject && !(!version.StartsWith("3.0.", StringComparison.Ordinal) && root["webhooks"] is JsonObject))
            throw new InvalidOperationException($"'{fullPath}' requires a paths object (or webhooks for OpenAPI 3.1 or 3.2).");
        if (prefix != null) ValidatePrefix(prefix);
        if (version.StartsWith("3.0.", StringComparison.Ordinal) && (root.ContainsKey("webhooks") || root.ContainsKey("jsonSchemaDialect") || root["components"]?["pathItems"] != null))
            throw new InvalidOperationException($"'{fullPath}' uses OpenAPI 3.1 fields with an OpenAPI 3.0 version declaration.");
        return new SourceDocument(fullPath, prefix?.Trim('/') ?? "", root);
    }

    private OpenApiDocument MergeSources(List<SourceDocument> sources, CancellationToken cancellationToken)
    {
        if (sources.Count == 0)
            throw new InvalidOperationException("No readable OpenAPI documents were found in the provided inputs.");
        var lookup = new Dictionary<string, SourceDocument>(_filePathComparer);
        foreach (SourceDocument source in sources)
            if (!lookup.TryAdd(source.FilePath, source))
                throw new InvalidOperationException($"OpenAPI file '{source.FilePath}' was supplied more than once; reference targets would be ambiguous.");

        bool is32 = sources.Any(static source => StringValue(source.Document["openapi"])!.StartsWith("3.2.", StringComparison.Ordinal));
        bool is31 = is32 || sources.Any(static source => StringValue(source.Document["openapi"])!.StartsWith("3.1.", StringComparison.Ordinal));
        Dictionary<string, HashSet<string>> reserved = JsonTraversal.ComponentSections.ToDictionary(static section => section.Section, static _ => new HashSet<string>(StringComparer.Ordinal));
        var operationIds = new HashSet<string>(StringComparer.Ordinal);
        foreach (SourceDocument source in sources)
        {
            cancellationToken.ThrowIfCancellationRequested();
            // The OpenAPI model performs the 3.0 nullable/exclusive-bound conversion when mixing versions.
            if (is31 && StringValue(source.Document["openapi"])!.StartsWith("3.0.", StringComparison.Ordinal))
                source.Document = UpgradeTo31(source.Document, source.FilePath);
            AllocateNames(source, reserved);
            JsonTraversal.Visit(source.Document, ObjectKind.Document, (obj, kind, pointer) =>
            {
                if (kind == ObjectKind.Operation && StringValue(obj["operationId"]) is string id && !source.OperationPointers.TryAdd(id, pointer))
                    source.AmbiguousOperationIds.Add(id);
                if (kind == ObjectKind.Schema)
                {
                    if (obj.ContainsKey("$id") || obj.ContainsKey("$dynamicRef") || obj.ContainsKey("$dynamicAnchor"))
                        throw new InvalidOperationException($"Schema resource scopes ($id/$dynamicRef/$dynamicAnchor) cannot be safely relocated: '{source.FilePath}' at {pointer}.");
                    if (StringValue(obj["$anchor"]) is string anchor && !source.Anchors.TryAdd(anchor, pointer))
                        throw new InvalidOperationException($"Duplicate schema anchor '{anchor}' in '{source.FilePath}'.");
                }
            });
        }

        // Keep originals intact until every cross-document pointer has been resolved.
        var transformed = new List<(SourceDocument Source, JsonObject Root)>();
        // Only MergeSameApi creates an unprefixed source, after combining the inputs in a single namespace.
        bool sameApi = sources.Count == 1 && sources[0].Prefix.Length == 0;
        foreach (SourceDocument source in sources)
        {
            cancellationToken.ThrowIfCancellationRequested();
            JsonObject root = (JsonObject)source.Document.DeepClone();
            Dictionary<string, List<(int Index, string Name, string Pointer)>>? inheritance = null;
            string operationPrefix = sameApi ? "" : ToSafeId(source.Prefix) + "_";
            JsonTraversal.Visit(root, ObjectKind.Document, (obj, kind, pointer) =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                // Introduced allOf children must still contain source references when traversal visits them.
                if (kind == ObjectKind.Schema && is31)
                    PreserveSchemaConstraints(obj);
                if (StringValue(obj["$ref"]) is string reference)
                    obj["$ref"] = RewriteReference(reference, source, lookup);
                if (kind == ObjectKind.Schema)
                {
                    obj.Remove("$anchor"); // All anchors are rewritten to unambiguous JSON pointers.
                    RewriteDiscriminator(obj, source, lookup, pointer, ref inheritance);
                }
                if (kind is ObjectKind.Operation or ObjectKind.Document)
                    RewriteSecurity(obj, source);
                if (kind == ObjectKind.Operation)
                {
                    string? declared = StringValue(obj["operationId"]);
                    string baseId = sameApi && declared != null ? declared : operationPrefix + ToSafeId(declared ?? pointer);
                    string id = baseId;
                    for (int suffix = 2; (sameApi && id != declared && source.OperationPointers.ContainsKey(id)) || !operationIds.Add(id); suffix++)
                        id = baseId + "_" + suffix;
                    obj["operationId"] = id;
                }
                if (kind == ObjectKind.Link)
                {
                    if (obj.ContainsKey("operationId") && obj.ContainsKey("operationRef"))
                        throw new InvalidOperationException($"Link at {pointer} cannot specify both operationId and operationRef.");
                    if (StringValue(obj["operationId"]) is string targetId)
                    {
                        if (source.AmbiguousOperationIds.Contains(targetId))
                            throw new InvalidOperationException($"Link at {pointer} references ambiguous operationId '{targetId}' in '{source.FilePath}'.");
                        if (!source.OperationPointers.TryGetValue(targetId, out string? targetPointer))
                            throw new InvalidOperationException($"Link at {pointer} references missing operationId '{targetId}' in '{source.FilePath}'.");
                        obj.Remove("operationId");
                        obj["operationRef"] = RewriteReference(targetPointer, source, lookup);
                    }
                    else if (StringValue(obj["operationRef"]) is string operationRef)
                        obj["operationRef"] = RewriteReference(operationRef, source, lookup);
                }
            });
            RenameKeys(root["components"] as JsonObject, source.ComponentRenameMaps);
            RenamePaths(root, source.Prefix);
            transformed.Add((source, root));
        }

        if (sameApi)
        {
            JsonObject root = transformed[0].Root;
            NormalizeInheritedSettings(root, root, transformed);
            return FinishMerge(root, is31, is32, cancellationToken);
        }

        var merged = new JsonObject
        {
            ["openapi"] = is32 ? "3.2.0" : is31 ? "3.1.1" : "3.0.3",
            ["info"] = new JsonObject { ["title"] = "Merged OpenAPI", ["version"] = "1.0.0" },
            ["paths"] = new JsonObject(), ["components"] = new JsonObject()
        };
        // Components must all be available before comparing operations that use cross-file references.
        foreach ((_, JsonObject root) in transformed)
            MergeComponents(merged, root);

        foreach ((_, JsonObject root) in transformed)
        {
            cancellationToken.ThrowIfCancellationRequested();
            NormalizeInheritedSettings(root, merged, transformed);
        }
        merged["components"] = new JsonObject();
        foreach ((_, JsonObject root) in transformed)
            MergeComponents(merged, root, transfer: true);

        var extensionValues = new Dictionary<string, JsonNode?>(StringComparer.Ordinal);
        var conflictingExtensions = new HashSet<string>(StringComparer.Ordinal);
        foreach ((_, JsonObject root) in transformed)
        {
            cancellationToken.ThrowIfCancellationRequested();
            foreach ((string key, JsonNode? value) in root)
            {
                // Keep merger-owned containers strict to avoid overwriting their provenance.
                if (!key.StartsWith("x-", StringComparison.Ordinal) || key is "x-merged-document-metadata" or "x-merged-postman-collections")
                    continue;
                if (!extensionValues.TryAdd(key, value) && !JsonNode.DeepEquals(extensionValues[key], value))
                    conflictingExtensions.Add(key);
            }
        }

        var postmanCollections = new JsonArray();
        var documentMetadata = new JsonArray();
        foreach ((SourceDocument source, JsonObject root) in transformed)
        {
            cancellationToken.ThrowIfCancellationRequested();
            MergePathMap(merged, root, "paths");
            MergePathMap(merged, root, "webhooks");
            MergeTags(merged, root);
            var postmanMetadata = new JsonObject();
            var scopedMetadata = new JsonObject();
            foreach ((string key, JsonNode? value) in root.Where(static entry => entry.Key.StartsWith("x-", StringComparison.Ordinal) || entry.Key == "jsonSchemaDialect"))
            {
                // These converter payloads describe the source collection, not the merged API.
                // In particular, collection variables and scripts must keep their original scope.
                if (sources.Count > 1 && key is "x-postman-warnings" or "x-postman-variables" or "x-postman-events" or "x-postman-unmapped-requests")
                    postmanMetadata[key] = value?.DeepClone();
                // Differing document extensions have no universal merge semantics; retain each source's value.
                else if (conflictingExtensions.Contains(key) || (sources.Count > 1 && key is "x-samples" or "x-tagGroups"))
                    scopedMetadata[key] = value?.DeepClone();
                else
                    MergeMetadata(merged, key, value, "document");
            }
            if (postmanMetadata.Count > 0)
                postmanCollections.Add((JsonNode?)new JsonObject { ["prefix"] = source.Prefix, ["metadata"] = postmanMetadata });
            if (scopedMetadata.Count > 0)
                documentMetadata.Add((JsonNode?)new JsonObject { ["prefix"] = source.Prefix, ["metadata"] = scopedMetadata });
        }
        if (postmanCollections.Count > 0)
            MergeMetadata(merged, "x-merged-postman-collections", postmanCollections, "document");
        if (documentMetadata.Count > 0)
            MergeMetadata(merged, "x-merged-document-metadata", documentMetadata, "document");
        return FinishMerge(merged, is31, is32, cancellationToken);
    }

    private OpenApiDocument FinishMerge(JsonObject merged, bool is31, bool is32, CancellationToken cancellationToken)
    {
        // References to reusable path items/callbacks are also part of the resulting document.
        EnsureUniqueOperationIds(merged);
        ValidateContract(merged, cancellationToken);
        if (PromoteNestedReferenceTargets(merged))
        {
            EnsureUniqueOperationIds(merged);
            ValidateContract(merged, cancellationToken);
        }
        OpenApiDocument result = ReadModel(merged, "merged output", validate: true);
        new OpenApiWalker(new SchemaKeywordPreserver(is31)).Walk(result);
        _versions.Add(result, new OutputVersion(is31, is32));
        // Verify the actual consumer-facing serialization, including model reference resolution.
        JsonObject emitted = JsonNode.Parse(ToJson(result))!.AsObject();
        ValidateContract(emitted, cancellationToken);
        return result;
    }

    private static void AllocateNames(SourceDocument source, Dictionary<string, HashSet<string>> reserved)
    {
        foreach ((string section, _) in JsonTraversal.ComponentSections)
        {
            var names = new Dictionary<string, string>(StringComparer.Ordinal);
            source.ComponentRenameMaps[section] = names;
            if (source.Document["components"]?[section] is not JsonObject entries)
                continue;
            foreach ((string name, _) in entries)
            {
                string candidate = IsComponentName(name) ? name : ToSafeId(name);
                if (reserved[section].Contains(candidate))
                    candidate = ToSafeId(source.Prefix) + "_" + candidate;
                string baseName = candidate;
                for (int suffix = 2; !reserved[section].Add(candidate); suffix++)
                    candidate = baseName + "_" + suffix;
                names.Add(name, candidate);
            }
        }
    }

    private static string RewriteReference(string reference, SourceDocument source, Dictionary<string, SourceDocument> lookup)
    {
        int hash = reference.IndexOf('#');
        string location = hash < 0 ? reference : reference[..hash];
        string fragment = hash < 0 ? "#" : reference[hash..];
        SourceDocument target = source;
        if (location.Length > 0)
        {
            if (Uri.TryCreate(location, UriKind.Absolute, out Uri? absolute) && !absolute.IsFile)
                throw new InvalidOperationException($"External reference '{reference}' in '{source.FilePath}' is not an included local document.");
            string targetPath = absolute?.IsFile == true ? absolute.LocalPath
                : Path.GetFullPath(Path.Combine(Path.GetDirectoryName(source.FilePath)!, Uri.UnescapeDataString(location)));
            if (!lookup.TryGetValue(targetPath, out target!))
            {
                // Runners can convert YAML files to JSON without rewriting their relative references.
                string extension = Path.GetExtension(targetPath);
                if (!(extension.Equals(".yaml", StringComparison.OrdinalIgnoreCase) || extension.Equals(".yml", StringComparison.OrdinalIgnoreCase)) ||
                    !lookup.TryGetValue(Path.ChangeExtension(targetPath, ".json"), out target!))
                    throw new InvalidOperationException($"Reference '{reference}' in '{source.FilePath}' targets a file that was not included in the merge.");
            }
        }
        fragment = Uri.UnescapeDataString(fragment);
        if (!fragment.StartsWith("#/", StringComparison.Ordinal))
        {
            if (!target.Anchors.TryGetValue(fragment.TrimStart('#'), out string? anchorPointer))
                throw new InvalidOperationException($"Unsupported or unresolved reference '{reference}' in '{source.FilePath}'.");
            fragment = anchorPointer;
        }
        if (!TryResolvePointer(target.Document, fragment, out _, uriEncoded: false))
            throw new InvalidOperationException($"Unresolved reference '{reference}' in '{source.FilePath}'.");
        string[] segments = fragment[2..].Split('/');
        for (int i = 0; i < segments.Length; i++)
            segments[i] = JsonTraversal.Unescape(segments[i]);
        if (segments.Length >= 3 && segments[0] == "components" && target.ComponentRenameMaps.TryGetValue(segments[1], out Dictionary<string, string>? names)
            && names.TryGetValue(segments[2], out string? name))
            segments[2] = name;
        else if (segments.Length >= 2 && segments[0] == "paths")
            segments[1] = PrefixPath(target.Prefix, segments[1]);
        else if (segments.Length >= 2 && segments[0] == "webhooks")
            segments[1] = WebhookName(target.Prefix, segments[1]);
        else
            throw new InvalidOperationException($"Reference '{reference}' targets a document location that is not retained by the merge.");
        for (int i = 0; i < segments.Length; i++)
            segments[i] = Uri.EscapeDataString(JsonTraversal.Escape(segments[i]));
        return "#/" + string.Join('/', segments);
    }

    private static Dictionary<string, List<(int Index, string Name, string Pointer)>> IndexInheritance(JsonObject schemas)
    {
        var index = new Dictionary<string, List<(int, string, string)>>(StringComparer.Ordinal);
        for (int i = 0; i < schemas.Count; i++)
        {
            (string name, JsonNode? child) = schemas.GetAt(i);
            if (child is not JsonObject schema || schema["allOf"] is not JsonArray parents)
                continue;
            string pointer = JsonPointerToken.Append("#/components/schemas/", name);
            foreach (JsonNode? node in parents)
            {
                if (node is not JsonObject parent || StringValue(parent["$ref"]) is not string reference)
                    continue;
                string key = Uri.UnescapeDataString(reference);
                if (!index.TryGetValue(key, out var children))
                    index.Add(key, children = []);
                children.Add((i, name, pointer));
            }
        }
        return index;
    }

    private static void RewriteDiscriminator(JsonObject schema, SourceDocument source, Dictionary<string, SourceDocument> lookup, string pointer,
        ref Dictionary<string, List<(int Index, string Name, string Pointer)>>? inheritance)
    {
        if (schema["discriminator"] is not JsonObject discriminator)
            return;
        if (discriminator["mapping"] is not JsonObject mapping)
        {
            mapping = new JsonObject();
            discriminator["mapping"] = mapping;
        }
        // Explicitly retain implicit discriminator values when a component gets renamed.
        foreach (string keyword in new[] { "oneOf", "anyOf" })
            if (schema[keyword] is JsonArray alternatives)
                foreach (JsonObject alternative in alternatives.OfType<JsonObject>())
                    if (StringValue(alternative["$ref"]) is string reference && reference.StartsWith("#/components/schemas/", StringComparison.Ordinal))
                    {
                        string name = JsonTraversal.Unescape(Uri.UnescapeDataString(reference["#/components/schemas/".Length..]));
                        if (!name.Contains('/') && !mapping.ContainsKey(name))
                            mapping[name] = reference;
                    }
        // allOf inheritance can use an implicit discriminator without listing descendants on the base schema.
        if (source.Document["components"]?["schemas"] is JsonObject schemas)
        {
            inheritance ??= IndexInheritance(schemas);
            if (inheritance.TryGetValue(pointer, out var children))
            {
                // Preserve the original repeated scan order. Earlier siblings become eligible on the next pass.
                var seen = new HashSet<string>(StringComparer.Ordinal) { pointer };
                var queue = new PriorityQueue<(string Name, string Pointer), (int Pass, int Index)>();
                foreach (var child in children)
                    queue.Enqueue((child.Name, child.Pointer), (0, child.Index));

                while (queue.TryDequeue(out var current, out var order))
                {
                    if (!seen.Add(current.Pointer))
                        continue;
                    if (!mapping.ContainsKey(current.Name))
                        mapping[current.Name] = current.Pointer;
                    if (inheritance.TryGetValue(current.Pointer, out var nested))
                        foreach (var child in nested)
                            queue.Enqueue((child.Name, child.Pointer), (child.Index > order.Index ? order.Pass : order.Pass + 1, child.Index));
                }
            }
        }
        for (int i = 0; i < mapping.Count; i++)
        {
            (string key, JsonNode? value) = mapping.GetAt(i);
            string reference = StringValue(value) ?? throw new InvalidOperationException($"Invalid discriminator mapping '{key}' in '{source.FilePath}'.");
            if (source.ComponentRenameMaps["schemas"].ContainsKey(reference))
                reference = JsonPointerToken.Append("#/components/schemas/", reference);
            mapping[key] = RewriteReference(reference, source, lookup);
        }
    }

    private static void RewriteSecurity(JsonObject obj, SourceDocument source)
    {
        if (!obj.ContainsKey("security"))
            return;
        if (obj["security"] is not JsonArray requirements)
            throw new InvalidOperationException($"Security must be an array in '{source.FilePath}'.");
        foreach (JsonNode? requirement in requirements)
        {
            if (requirement is not JsonObject original)
                throw new InvalidOperationException($"Invalid security requirement in '{source.FilePath}'.");
            foreach ((string key, JsonNode? value) in Detach(original))
            {
                if (!source.ComponentRenameMaps["securitySchemes"].TryGetValue(key, out string? renamed))
                    throw new InvalidOperationException($"Security requirement references missing security scheme '{key}' in '{source.FilePath}'.");
                original[renamed] = value;
            }
        }
    }

    // A JsonNode can have only one parent. Detach complete maps before transferring their subtrees.
    private static KeyValuePair<string, JsonNode?>[] Detach(JsonObject map)
    {
        var entries = map.ToArray();
        map.Clear();
        return entries;
    }

    private static void RenameKeys(JsonObject? components, Dictionary<string, Dictionary<string, string>> maps)
    {
        if (components == null)
            return;
        foreach ((string section, Dictionary<string, string> names) in maps)
        {
            if (components[section] is not JsonObject entries)
                continue;
            if (names.Any(static pair => pair.Key != pair.Value))
                foreach ((string key, JsonNode? value) in Detach(entries))
                    entries[names[key]] = value;
        }
    }

    private static string WebhookName(string prefix, string name) => prefix.Length == 0 ? name : ToSafeId(prefix) + "_" + name;

    private static void RenamePaths(JsonObject root, string prefix)
    {
        foreach (string section in new[] { "paths", "webhooks" })
        {
            if (root[section] is not JsonObject paths)
                continue;
            foreach ((string key, JsonNode? value) in Detach(paths))
            {
                string newKey = section == "paths" && key.StartsWith("x-", StringComparison.Ordinal) ? key : section == "paths" ? PrefixPath(prefix, key) : WebhookName(prefix, key);
                if (!paths.TryAdd(newKey, value))
                    throw new InvalidOperationException($"Multiple paths become '{newKey}' after applying prefix '{prefix}'.");
            }
        }
    }

    private static void MergeComponents(JsonObject merged, JsonObject source, bool transfer = false, bool reuseIdentical = false)
    {
        if (source["components"] is not JsonObject components)
            return;
        foreach ((string section, JsonNode? entries) in components)
        {
            if (section.StartsWith("x-", StringComparison.Ordinal))
            {
                MergeMetadata(merged["components"]!.AsObject(), section, entries, "components");
                continue;
            }
            if (!JsonTraversal.ComponentSections.Any(item => item.Section == section) || entries is not JsonObject map)
                throw new InvalidOperationException($"Unsupported component section '{section}'.");
            JsonObject destination = (merged["components"]![section] ??= new JsonObject()).AsObject();
            IEnumerable<KeyValuePair<string, JsonNode?>> members = transfer ? Detach(map) : map;
            foreach ((string name, JsonNode? value) in members)
                if (!destination.TryAdd(name, transfer ? value : value?.DeepClone()) &&
                    !(reuseIdentical && JsonNode.DeepEquals(destination[name], value)))
                    throw new InvalidOperationException($"Component name collision: {section}/{name}.");
        }
    }

    private OpenApiDocument ReadModel(JsonObject root, string context, bool validate)
    {
        using MemoryStream stream = _memoryStreamUtil.GetSync();
        using (var writer = new Utf8JsonWriter(stream))
            root.WriteTo(writer);
        stream.Position = 0;
        ReadResult read = OpenApiDocument.Load(stream, OpenApiConstants.Json, new OpenApiReaderSettings
        {
            LoadExternalRefs = false,
            RuleSet = validate ? ValidationRuleSet.GetDefaultRuleSet() : ValidationRuleSet.GetEmptyRuleSet()
        });
        if (read.Document == null || read.Diagnostic?.Errors.Count > 0)
            throw new InvalidOperationException($"Invalid {context}: " + string.Join("; ", read.Diagnostic?.Errors.Select(static error => error.ToString()) ?? []));
        if (validate)
        {
            OpenApiError[] errors = read.Document.Validate(ValidationRuleSet.GetDefaultRuleSet()).ToArray();
            if (errors.Length > 0)
                throw new InvalidOperationException($"Invalid {context}: " + string.Join("; ", errors.Select(static error => error.ToString())));
        }
        return read.Document;
    }

    private JsonObject UpgradeTo31(JsonObject root, string context)
    {
        // Normalize publisher schema shapes before the model reader sees the 3.0 document.
        JsonTraversal.Visit(root, ObjectKind.Document, static (_, _, _) => { });
        OpenApiDocument document = ReadModel(root, context, validate: false);
        new OpenApiWalker(new SchemaKeywordPreserver(false)).Walk(document);
        using var text = new StringWriter();
        document.SerializeAsV31(new OpenApiJsonWriter(text));
        return JsonNode.Parse(text.ToString())!.AsObject();
    }

    private static void PreserveSchemaConstraints(JsonObject schema)
    {
        // The model exposes const as string; singleton enums preserve non-string JSON values exactly.
        if (schema.TryGetPropertyValue("const", out JsonNode? constant) && StringValue(constant) == null)
        {
            var values = new JsonArray(constant?.DeepClone());
            if (schema.ContainsKey("enum"))
                (schema["allOf"] ??= new JsonArray()).AsArray().Add((JsonNode?)new JsonObject { ["enum"] = values });
            else
                schema["enum"] = values;
            schema.Remove("const");
        }
        // Reference-holder models can omit JSON Schema siblings. allOf preserves the same conjunction.
        if (schema.Count > 1 && StringValue(schema["$ref"]) is string reference)
        {
            schema.Remove("$ref");
            (schema["allOf"] ??= new JsonArray()).AsArray().Insert(0, new JsonObject { ["$ref"] = reference });
        }
    }

    private static void ValidatePrefix(string prefix)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(prefix);
        string trimmed = prefix.Trim('/');
        if (trimmed.Length == 0 || trimmed.Any(static ch => char.IsWhiteSpace(ch) || ch is '?' or '#' or '{' or '}' or '\\') ||
            trimmed.Split('/').Any(static segment => segment is "" or "." or ".."))
            throw new ArgumentException($"Invalid OpenAPI path prefix '{prefix}'.", nameof(prefix));
    }

    private static string PrefixPath(string prefix, string path)
    {
        // Template names identify parameters; they are replaced by values before constructing the request URL.
        string literalPath = System.Text.RegularExpressions.Regex.Replace(path, @"\{[^{}]+\}", "");
        if (!path.StartsWith('/') || literalPath.Contains('?') || literalPath.Contains('#') || literalPath.Any(char.IsWhiteSpace))
            throw new InvalidOperationException($"Invalid OpenAPI path '{path}'.");
        if (prefix.Length == 0) return path;
        string start = "/" + prefix.Trim('/');
        return path == start || path.StartsWith(start + "/", StringComparison.Ordinal) ? path : start + path;
    }

    private static string ToSafeId(string value)
    {
        if (value.Length != 0 && value[0] != '_' && value[^1] != '_' && !value.Contains("__", StringComparison.Ordinal) &&
            !value.AsSpan().ContainsAnyExcept("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_"))
            return value;

        using var builder = new PooledStringBuilder(stackalloc char[128]);
        foreach (char ch in value)
        {
            char next = char.IsAsciiLetterOrDigit(ch) || ch == '_' ? ch : '_';
            if (next != '_' || builder.Length == 0 || builder.AsSpan()[^1] != '_')
                builder.Append(next);
        }
        ReadOnlySpan<char> result = builder.AsSpan().Trim('_');
        return result.IsEmpty ? "default" : result.ToString();
    }

    private static bool IsComponentName(string name) => name.Length > 0 && name.All(static ch => char.IsAsciiLetterOrDigit(ch) || ch is '_' or '-' or '.');
    private static string? StringValue(JsonNode? node) => node is JsonValue value && value.TryGetValue(out string? result) ? result : null;
    private static bool IsYamlFile(string path) => Path.GetExtension(path).Equals(".yaml", StringComparison.OrdinalIgnoreCase) || Path.GetExtension(path).Equals(".yml", StringComparison.OrdinalIgnoreCase);
    private static bool IsSupportedFile(string path) => IsYamlFile(path) || Path.GetExtension(path).Equals(".json", StringComparison.OrdinalIgnoreCase);
    private static bool LooksLikeOpenApi(string content) => System.Text.RegularExpressions.Regex.IsMatch(content, "(?m)^\\s*(?:[\"']?(?:openapi|swagger)[\"']?)\\s*:") || content.Contains("\"openapi\"", StringComparison.Ordinal) || content.Contains("\"swagger\"", StringComparison.Ordinal);

    private static readonly System.Buffers.SearchValues<char> _jsonSpecialChars = System.Buffers.SearchValues.Create(
        "\"\\\u0000\u0001\u0002\u0003\u0004\u0005\u0006\u0007\u0008\u0009\u000a\u000b\u000c\u000d\u000e\u000f" +
        "\u0010\u0011\u0012\u0013\u0014\u0015\u0016\u0017\u0018\u0019\u001a\u001b\u001c\u001d\u001e\u001f");

    private static string EscapeUnescapedJsonControlCharacters(string json)
    {
        if (json.AsSpan().IndexOfAnyExceptInRange(' ', char.MaxValue) < 0)
            return json;

        using var builder = new PooledStringBuilder(stackalloc char[256]);
        const string hex = "0123456789ABCDEF";
        int start = 0;
        bool inString = false;
        for (int i = 0; i < json.Length; i++)
        {
            ReadOnlySpan<char> remaining = json.AsSpan(i);
            int next = inString ? remaining.IndexOfAny(_jsonSpecialChars) : remaining.IndexOf('"');
            if (next < 0)
                break;

            i += next;
            char ch = json[i];
            if (ch == '"')
                inString = !inString;
            else if (ch == '\\')
            {
                if (++i == json.Length)
                    break;
                if (json[i] < ' ')
                    throw new JsonException("A control character cannot follow an unpaired JSON escape character.");
            }
            else
            {
                if (start == 0)
                    builder.EnsureCapacity(json.Length);
                builder.Append(json.AsSpan(start, i - start));
                start = i + 1;
                builder.Append('\\', 'u', '0');
                builder.Append('0', hex[ch >> 4], hex[ch & 15]);
            }
        }
        if (start == 0)
            return json;

        builder.Append(json.AsSpan(start));
        return builder.ToString();
    }
}
