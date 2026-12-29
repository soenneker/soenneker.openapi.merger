using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;
using Soenneker.OpenApi.Merger.Dtos;

namespace Soenneker.OpenApi.Merger;

public sealed partial class OpenApiMerger
{
    private static void NormalizeInheritedSettings(JsonObject root, JsonObject merged,
        List<(SourceDocument Source, JsonObject Root)> documents)
    {
        if (root.ContainsKey("servers") && root["servers"] is not JsonArray)
            throw new InvalidOperationException("Root servers must be an array.");

        JsonNode Resolve(string reference)
        {
            if (TryResolvePointer(merged, reference, out JsonNode? component))
                return component!;
            foreach ((_, JsonObject document) in documents)
                if (TryResolvePointer(document, reference, out JsonNode? target))
                    return target!;
            throw new InvalidOperationException($"Unresolved reference '{reference}'.");
        }

        JsonObject Dereference(JsonObject obj, HashSet<string> visited)
        {
            if (StringValue(obj["$ref"]) is not string reference)
                return obj;
            if (!visited.Add(reference))
                throw new InvalidOperationException($"Circular path-item or parameter reference '{reference}'.");
            if (Resolve(reference) is not JsonObject target)
                throw new InvalidOperationException($"Reference '{reference}' must target an object.");
            JsonObject result = (JsonObject)Dereference(target, visited).DeepClone();
            foreach ((string key, JsonNode? value) in obj)
            {
                if (key == "$ref") continue;
                if (result.ContainsKey(key) && key is not "summary" and not "description" &&
                    !JsonNode.DeepEquals(result[key], value))
                    throw new InvalidOperationException($"Conflicting sibling '{key}' on reference '{reference}'.");
                result[key] = value?.DeepClone();
            }

            return result;
        }

        List<(string Name, string Location, JsonNode Node)> Parameters(JsonNode? node, string pointer)
        {
            if (node == null)
                return [];
            if (node is not JsonArray array)
                throw new InvalidOperationException($"Parameters at {pointer} must be an array.");
            var result = new List<(string Name, string Location, JsonNode Node)>(array.Count);
            HashSet<(string, string)>? names = array.Count > 1 ? new(array.Count) : null;
            foreach (JsonNode? item in array)
            {
                if (item is not JsonObject parameter)
                    throw new InvalidOperationException($"Invalid parameter at {pointer}.");
                JsonObject resolved = parameter.ContainsKey("$ref") ? Dereference(parameter, new HashSet<string>(StringComparer.Ordinal)) : parameter;
                string name = StringValue(resolved["name"]) ??
                              throw new InvalidOperationException($"Parameter at {pointer} has no name.");
                string location = StringValue(resolved["in"]) ??
                                  throw new InvalidOperationException(
                                      $"Parameter '{name}' at {pointer} has no location.");
                if (names != null && !names.Add((name, location)))
                    throw new InvalidOperationException($"Duplicate parameter '{name}' in '{location}' at {pointer}.");
                result.Add((name, location, parameter));
            }

            return result;
        }

        void NormalizeParameters(JsonObject operation, JsonNode? local,
            List<(string Name, string Location, JsonNode Node)> inheritedParameters, string pointer, string method)
        {
            var localParameters = Parameters(local, pointer + "/" + method);
            if (inheritedParameters.Count != 0 || localParameters.Count > 1)
            {
                int localCount = localParameters.Count;
                foreach (var inherited in inheritedParameters)
                {
                    int index = 0;
                    while (index < localCount && (localParameters[index].Name != inherited.Name ||
                                                  localParameters[index].Location != inherited.Location))
                        index++;
                    if (index == localCount)
                        localParameters.Add(inherited);
                }

                localParameters.Sort(static (left, right) =>
                {
                    int location = string.CompareOrdinal(left.Location, right.Location);
                    return location != 0 ? location : string.CompareOrdinal(left.Name, right.Name);
                });
                // Local nodes belong to this operation. Only inherited nodes need copies.
                var effective = local as JsonArray ?? new JsonArray();
                effective.Clear();
                foreach (var parameter in localParameters)
                    effective.Add(parameter.Node.Parent is null ? parameter.Node : parameter.Node.DeepClone());
                if (local is null) operation["parameters"] = effective;
            }
        }

        JsonTraversal.Visit(root, ObjectKind.Document, (obj, kind, pointer) =>
        {
            if (kind != ObjectKind.PathItem)
                return;
            if (obj.ContainsKey("servers") && obj["servers"] is not JsonArray)
                throw new InvalidOperationException($"Servers at {pointer} must be an array.");
            if (obj.ContainsKey("$ref"))
            {
                JsonObject resolved = Dereference(obj, new HashSet<string>(StringComparer.Ordinal));
                obj.Clear();
                foreach ((string key, JsonNode? value) in Detach(resolved))
                    obj[key] = value;
            }

            List<(string Name, string Location, JsonNode Node)> inheritedParameters =
                Parameters(obj["parameters"], pointer);
            JsonNode? servers = obj["servers"] is JsonArray pathServers && pathServers.Count > 0 ? pathServers :
                root["servers"] is JsonArray rootServers && rootServers.Count > 0 ? rootServers :
                null;
            foreach ((string method, JsonNode? node) in JsonTraversal.Operations(obj))
            {
                if (node is not JsonObject operation)
                    continue;
                if (operation.ContainsKey("servers") && operation["servers"] is not JsonArray)
                    throw new InvalidOperationException($"Servers at {pointer}/{method} must be an array.");
                JsonNode? local = operation["parameters"];
                if (local != null || inheritedParameters.Count != 0)
                    NormalizeParameters(operation, local, inheritedParameters, pointer, method);
                if (!operation.ContainsKey("security"))
                    operation["security"] = root["security"]?.DeepClone() ?? new JsonArray();
                if (operation["servers"] is not JsonArray operationServers || operationServers.Count == 0)
                    operation["servers"] = servers?.DeepClone() ?? new JsonArray(new JsonObject { ["url"] = "/" });
            }

            // Settings are now operation-local, so merging another method cannot change its inheritance.
            obj.Remove("parameters");
            obj.Remove("servers");
        });
    }

    private static void MergePathMap(JsonObject merged, JsonObject source, string section, bool sameApi = false)
    {
        if (source[section] is not JsonObject paths)
            return;
        JsonObject destination = (merged[section] ??= new JsonObject()).AsObject();
        foreach ((string path, JsonNode? node) in Detach(paths))
        {
            if (section == "paths" && path.StartsWith("x-", StringComparison.Ordinal))
            {
                MergeMetadata(destination, path, node, section);
                continue;
            }

            if (node is not JsonObject candidate)
                throw new InvalidOperationException($"Path '{path}' must contain a path item.");
            if (destination[path] is not JsonObject existing)
            {
                destination[path] = candidate;
                continue;
            }

            if (sameApi && JsonNode.DeepEquals(existing, candidate)) continue;
            bool hasExistingMethods = sameApi && (existing.ContainsKey("$ref") || JsonTraversal.Operations(existing).Any());

            foreach ((string field, JsonNode? value) in candidate)
            {
                if (field == "additionalOperations" && value is JsonObject additional)
                {
                    JsonObject target = (existing[field] ??= new JsonObject()).AsObject();
                    foreach ((string method, JsonNode? extra) in additional)
                    {
                        if (extra is not JsonObject extraOperation)
                            throw new InvalidOperationException($"Operation '{method} {path}' must be an object.");
                        if (target[method] is JsonObject prior)
                        {
                            if (!JsonNode.DeepEquals(OperationSignature(prior, merged), OperationSignature(extraOperation, merged)))
                                throw new InvalidOperationException($"Multiple source documents produced different operations for '{method} {path}'.");
                            MergeDocumentation(prior, extraOperation, merged);
                        }
                        else
                            target[method] = extraOperation.DeepClone();
                    }
                    continue;
                }
                if (!JsonTraversal.IsHttpMethod(field))
                {
                    if (hasExistingMethods && field is ("parameters" or "servers" or "$ref") && !existing.ContainsKey(field))
                        throw new InvalidOperationException($"Adding '{field}' at '{path}' would change existing operations. Set it on the new operation instead.");
                    MergeMetadata(existing, field, value, path);
                    continue;
                }

                if (value is not JsonObject operation)
                    throw new InvalidOperationException($"Operation '{field} {path}' must be an object.");
                if (existing[field] is not JsonObject previous)
                {
                    existing[field] = operation.DeepClone();
                    continue;
                }

                if (sameApi && JsonNode.DeepEquals(previous, operation)) continue;
                JsonObject enrichedPrevious = (JsonObject)previous.DeepClone();
                JsonObject enrichedOperation = (JsonObject)operation.DeepClone();
                FillMissingResponseSchemas(enrichedPrevious, enrichedOperation, sameApi);
                if (!JsonNode.DeepEquals(OperationSignature(enrichedPrevious, merged), OperationSignature(enrichedOperation, merged)))
                    throw new InvalidOperationException(
                        $"Multiple source documents produced different operations for '{field} {path}'.");
                existing[field] = enrichedPrevious;
                MergeDocumentation(enrichedPrevious, enrichedOperation, merged);
            }
        }
    }

    private static JsonObject OperationSignature(JsonObject operation, JsonObject merged)
    {
        JsonObject copy = (JsonObject)SortObject(operation);
        var components = new JsonObject();
        var names = new Dictionary<string, string>(StringComparer.Ordinal);
        int referenceDepth = 0;

        string AddReference(string reference, ObjectKind kind)
        {
            string decoded = Uri.UnescapeDataString(reference);
            if (!decoded.StartsWith("#/components/", StringComparison.Ordinal))
                return reference;
            if (names.TryGetValue(decoded, out string? assigned))
                return assigned;
            if (!TryResolvePointer(merged, reference, out JsonNode? target))
                throw new InvalidOperationException($"Unresolved reference '{reference}' while comparing operations.");
            string name = "component" + names.Count;
            string canonical = "#/components/" + name;
            names.Add(decoded, canonical);
            JsonNode component = SortObject(target!);
            components[name] = component;
            if (++referenceDepth > 128)
                throw new InvalidOperationException(
                    "Component reference graph exceeds the supported comparison depth.");
            try
            {
                Normalize(component, kind);
            }
            finally
            {
                referenceDepth--;
            }

            return canonical;
        }

        void Normalize(JsonNode node, ObjectKind initialKind)
        {
            JsonTraversal.Visit(node, initialKind, (obj, kind, _) =>
            {
                obj.Remove("summary");
                obj.Remove("description");
                obj.Remove("externalDocs");
                if (kind is ObjectKind.Schema or ObjectKind.Parameter or ObjectKind.Header or ObjectKind.MediaType)
                {
                    obj.Remove("example");
                    obj.Remove("examples");
                }

                if (kind == ObjectKind.Operation)
                {
                    obj.Remove("operationId");
                    obj.Remove("tags");
                    if (obj["security"] is JsonArray security)
                    {
                        foreach (JsonObject requirement in security.OfType<JsonObject>())
                        {
                            var renamed = new JsonObject();
                            foreach ((string scheme, JsonNode? scopes) in requirement)
                            {
                                string schemeReference = JsonPointerToken.Append("#/components/securitySchemes/", scheme);
                                string name = AddReference(schemeReference, ObjectKind.SecurityScheme);
                                renamed[name] = scopes?.DeepClone();
                                // Unused OAuth scopes and scope descriptions do not change this operation's contract.
                                string componentName = name["#/components/".Length..];
                                if (components[componentName]?["flows"] is JsonObject flows)
                                {
                                    HashSet<string?> required = (scopes as JsonArray)?.Select(StringValue)
                                        .ToHashSet(StringComparer.Ordinal) ?? [];
                                    foreach (JsonObject flow in flows.Select(static entry => entry.Value)
                                                                     .OfType<JsonObject>())
                                        if (flow["scopes"] is JsonObject advertised)
                                            foreach (string scope in advertised.Select(static entry => entry.Key)
                                                                               .ToArray())
                                                if (!required.Contains(scope))
                                                    advertised.Remove(scope);
                                                else
                                                    advertised[scope] = "";
                                }
                            }

                            requirement.Clear();
                            foreach ((string key, JsonNode? value) in renamed)
                                requirement[key] = value?.DeepClone();
                        }
                    }
                }

                if (StringValue(obj["$ref"]) is string reference)
                    obj["$ref"] = AddReference(reference, kind);
                if (kind == ObjectKind.Schema && obj["discriminator"]?["mapping"] is JsonObject mapping)
                    foreach ((string key, JsonNode? value) in mapping.ToArray())
                        if (StringValue(value) is string mappingRef)
                            mapping[key] = AddReference(mappingRef, ObjectKind.Schema);
            });
        }

        Normalize(copy, ObjectKind.Operation);
        return new JsonObject { ["operation"] = copy, ["components"] = components };
    }

    private static JsonNode SortObject(JsonNode node)
    {
        if (node is JsonObject obj)
        {
            var result = new JsonObject();
            for (int i = 1; i < obj.Count; i++)
            {
                if (string.CompareOrdinal(obj.GetAt(i - 1).Key, obj.GetAt(i).Key) <= 0)
                    continue;

                var entries = obj.ToArray();
                Array.Sort(entries, static (left, right) => string.CompareOrdinal(left.Key, right.Key));
                foreach ((string key, JsonNode? value) in entries)
                    result[key] = value == null ? null : SortObject(value);
                return result;
            }

            for (int i = 0; i < obj.Count; i++)
            {
                (string key, JsonNode? value) = obj.GetAt(i);
                result[key] = value == null ? null : SortObject(value);
            }
            return result;
        }

        if (node is JsonArray array)
        {
            var result = new JsonArray();
            for (int i = 0; i < array.Count; i++)
                result.Add(array[i] is JsonNode item ? SortObject(item) : null);
            return result;
        }
        return node.DeepClone();
    }

    private static void MergeDocumentation(JsonObject target, JsonObject candidate, JsonObject merged,
        ObjectKind initialKind = ObjectKind.Operation, HashSet<(JsonObject, JsonObject)>? visited = null)
    {
        visited ??= [];
        if (!visited.Add((target, candidate))) return;
        JsonTraversal.Visit(target, initialKind, (obj, kind, pointer) =>
        {
            if (!TryResolvePointer(candidate, pointer, out JsonNode? matching, uriEncoded: false) ||
                matching is not JsonObject other)
                return;
            foreach (string key in new[] { "summary", "description" })
                if (StringValue(other[key]) is string text && text.Length > (StringValue(obj[key])?.Length ?? 0))
                    obj[key] = text;
            if (kind is ObjectKind.Schema or ObjectKind.MediaType or ObjectKind.Parameter or ObjectKind.Header)
                MergeDocumentationExamples(obj, other, kind);
            if (StringValue(obj["$ref"]) is string left && StringValue(other["$ref"]) is string right &&
                TryResolvePointer(merged, left, out JsonNode? leftNode) && leftNode is JsonObject leftObject &&
                TryResolvePointer(merged, right, out JsonNode? rightNode) && rightNode is JsonObject rightObject)
                MergeDocumentation(leftObject, rightObject, merged, kind, visited);
        });
        if (candidate["tags"] is JsonArray tags)
        {
            JsonArray targetTags = (target["tags"] ??= new JsonArray()).AsArray();
            foreach (JsonNode? tag in tags)
                if (!targetTags.Any(existing => JsonNode.DeepEquals(existing, tag)))
                    targetTags.Add(tag?.DeepClone());
        }
    }

    private static void MergeTags(JsonObject merged, JsonObject source)
    {
        if (source["tags"] is not JsonArray tags)
            return;
        JsonArray destination = (merged["tags"] ??= new JsonArray()).AsArray();
        if (tags.Count == 0) return;

        // Preserve first-match semantics for duplicate names, including unnamed tags.
        Dictionary<string, JsonObject>? byName = null;
        JsonObject? unnamed = null;
        if (tags.Count > 4)
        {
            byName = new Dictionary<string, JsonObject>(Math.Max(destination.Count, tags.Count), StringComparer.Ordinal);
            foreach (JsonNode? node in destination)
            {
                if (node is not JsonObject item) continue;
                if (StringValue(item["name"]) is string name)
                    byName.TryAdd(name, item);
                else
                    unnamed ??= item;
            }
        }

        foreach (JsonNode? node in tags)
        {
            if (node is not JsonObject tag) continue;
            string? name = StringValue(tag["name"]);
            JsonObject? existing = null;
            if (byName != null)
                existing = name == null ? unnamed : byName.GetValueOrDefault(name);
            else
            {
                foreach (JsonNode? candidate in destination)
                {
                    if (candidate is not JsonObject item || StringValue(item["name"]) != name) continue;
                    existing = item;
                    break;
                }
            }
            if (existing == null)
            {
                var copy = (JsonObject)tag.DeepClone();
                destination.Add((JsonNode)copy);
                if (name == null) unnamed = copy;
                else byName?.Add(name, copy);
                continue;
            }

            string context = "tag " + name;
            foreach ((string key, JsonNode? value) in tag)
                MergeMetadata(existing, key, value, context);
        }
    }

    private static void MergeMetadata(JsonObject target, string key, JsonNode? value, string context)
    {
        if (!target.ContainsKey(key))
            target[key] = value?.DeepClone();
        else if (key is "description" or "summary")
        {
            if ((StringValue(value)?.Length ?? 0) > (StringValue(target[key])?.Length ?? 0))
                target[key] = value?.DeepClone();
        }
        else if (!JsonNode.DeepEquals(target[key], value))
            throw new InvalidOperationException($"Conflicting '{key}' metadata at {context}.");
    }

    private static void EnsureUniqueOperationIds(JsonObject root)
    {
        var ids = new HashSet<string>(StringComparer.Ordinal);
        JsonTraversal.Visit(root, ObjectKind.Document, (obj, kind, pointer) =>
        {
            if (kind != ObjectKind.Operation)
                return;
            string baseId = StringValue(obj["operationId"]) ?? ToSafeId(pointer);
            string id = baseId;
            for (int suffix = 2; !ids.Add(id); suffix++)
                id = baseId + "_" + suffix;
            if (StringValue(obj["operationId"]) != id)
                obj["operationId"] = id;
        });
    }
}
