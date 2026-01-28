using Newtonsoft.Json.Linq;

namespace RedisCompare.Services;

public class JsonComparisonService
{
    /// <summary>
    /// Compares two JSON strings and returns the paths that differ.
    /// </summary>
    /// <param name="json1">First JSON string</param>
    /// <param name="json2">Second JSON string</param>
    /// <returns>List of paths that differ, empty if equal</returns>
    public List<string> Compare(string? json1, string? json2)
    {
        var differences = new List<string>();
        
        if (json1 == null && json2 == null)
            return differences;
        
        if (json1 == null)
        {
            differences.Add("(entire value missing in cluster 1)");
            return differences;
        }
        
        if (json2 == null)
        {
            differences.Add("(entire value missing in cluster 2)");
            return differences;
        }

        // First try exact string comparison (fastest)
        if (json1 == json2)
            return differences;

        try
        {
            var token1 = JToken.Parse(json1);
            var token2 = JToken.Parse(json2);
            
            if (JToken.DeepEquals(token1, token2))
                return differences;

            FindDifferences(token1, token2, "", differences);
            
            if (differences.Count == 0)
            {
                differences.Add("(values differ)");
            }
        }
        catch (Exception)
        {
            // If parsing fails, just note they're different
            differences.Add("(values differ - not valid JSON)");
        }

        return differences;
    }

    /// <summary>
    /// Checks if two JSON strings are equal.
    /// </summary>
    public bool AreEqual(string? json1, string? json2)
    {
        return Compare(json1, json2).Count == 0;
    }

    private void FindDifferences(JToken token1, JToken token2, string path, List<string> differences, int maxDifferences = 10)
    {
        // Limit the number of differences to avoid huge reports
        if (differences.Count >= maxDifferences)
            return;

        if (token1.Type != token2.Type)
        {
            var pathDisplay = string.IsNullOrEmpty(path) ? "(root)" : path;
            differences.Add($"{pathDisplay} (type: {token1.Type} vs {token2.Type})");
            return;
        }

        switch (token1.Type)
        {
            case JTokenType.Object:
                var obj1 = (JObject)token1;
                var obj2 = (JObject)token2;
                
                var allKeys = obj1.Properties().Select(p => p.Name)
                    .Union(obj2.Properties().Select(p => p.Name))
                    .Distinct();

                foreach (var key in allKeys)
                {
                    if (differences.Count >= maxDifferences) break;
                    
                    var newPath = string.IsNullOrEmpty(path) ? key : $"{path}.{key}";
                    
                    if (!obj1.ContainsKey(key))
                    {
                        differences.Add($"{newPath} (missing in cluster 1)");
                    }
                    else if (!obj2.ContainsKey(key))
                    {
                        differences.Add($"{newPath} (missing in cluster 2)");
                    }
                    else
                    {
                        FindDifferences(obj1[key]!, obj2[key]!, newPath, differences, maxDifferences);
                    }
                }
                break;

            case JTokenType.Array:
                var arr1 = (JArray)token1;
                var arr2 = (JArray)token2;

                if (arr1.Count != arr2.Count)
                {
                    var pathDisplay = string.IsNullOrEmpty(path) ? "(root)" : path;
                    differences.Add($"{pathDisplay} (array length: {arr1.Count} vs {arr2.Count})");
                }

                var minLength = Math.Min(arr1.Count, arr2.Count);
                for (int i = 0; i < minLength; i++)
                {
                    if (differences.Count >= maxDifferences) break;
                    FindDifferences(arr1[i], arr2[i], $"{path}[{i}]", differences, maxDifferences);
                }
                break;

            default:
                if (!JToken.DeepEquals(token1, token2))
                {
                    var pathDisplay = string.IsNullOrEmpty(path) ? "(root)" : path;
                    differences.Add($"{pathDisplay} (value differs)");
                }
                break;
        }
    }
}
