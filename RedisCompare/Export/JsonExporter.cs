using Newtonsoft.Json;
using RedisCompare.Models;

namespace RedisCompare.Export;

public class JsonExporter
{
    // Save reports to the project root folder (3 levels up from bin/Debug/net8.0)
    private static readonly string ReportsFolder = Path.GetFullPath(
        Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "Reports"));

    public static string GetReportsFolder() => ReportsFolder;

    public static string GetFilePath(string? outputPath = null)
    {
        // Ensure Reports folder exists
        if (!Directory.Exists(ReportsFolder))
        {
            Directory.CreateDirectory(ReportsFolder);
        }

        var fileName = outputPath ?? GenerateFileName();
        
        // If no full path provided, save to Reports folder
        if (!Path.IsPathRooted(fileName))
        {
            fileName = Path.Combine(ReportsFolder, fileName);
        }

        return fileName;
    }

    private static string GenerateFileName()
    {
        var timestamp = DateTime.Now.ToString("yyyy-MM-dd_HHmmss");
        return $"comparison_{timestamp}.json";
    }

    public static string MaskPassword(string connectionString)
    {
        if (connectionString.Contains("password=", StringComparison.OrdinalIgnoreCase))
        {
            var startIndex = connectionString.IndexOf("password=", StringComparison.OrdinalIgnoreCase) + 9;
            var endIndex = connectionString.IndexOf(',', startIndex);
            if (endIndex == -1) endIndex = connectionString.Length;
            var password = connectionString.Substring(startIndex, endIndex - startIndex);
            return connectionString.Replace(password, "****");
        }

        if (connectionString.StartsWith("redis://", StringComparison.OrdinalIgnoreCase))
        {
            try
            {
                var uri = new Uri(connectionString);
                if (!string.IsNullOrEmpty(uri.UserInfo))
                {
                    return connectionString.Replace(uri.UserInfo, "****");
                }
            }
            catch
            {
                // Ignore parsing errors
            }
        }

        return connectionString;
    }
}

/// <summary>
/// Streams comparison results directly to a JSON file to avoid memory issues with large datasets.
/// </summary>
public class StreamingJsonExporter : IAsyncDisposable
{
    private readonly StreamWriter _writer;
    private readonly JsonTextWriter _jsonWriter;
    private readonly string _filePath;
    private bool _mismatchesStarted = false;
    
    // Store summary values to write at the end
    private int _totalKeysScanned;
    private int _matchingKeysCount;
    private int _mismatchedKeysCount;
    private int _missingInCluster1Count;
    private int _missingInCluster2Count;

    public string FilePath => _filePath;

    public StreamingJsonExporter(string? outputPath = null)
    {
        _filePath = JsonExporter.GetFilePath(outputPath);
        _writer = new StreamWriter(_filePath, false, System.Text.Encoding.UTF8, bufferSize: 65536);
        _jsonWriter = new JsonTextWriter(_writer) { Formatting = Formatting.Indented };
    }

    public async Task WriteHeaderAsync(string cluster1Url, string cluster2Url, string pattern, DateTime comparisonTime)
    {
        await _jsonWriter.WriteStartObjectAsync(); // {

        // Metadata
        await _jsonWriter.WritePropertyNameAsync("Metadata");
        await _jsonWriter.WriteStartObjectAsync();
        await _jsonWriter.WritePropertyNameAsync("Cluster1");
        await _jsonWriter.WriteValueAsync(JsonExporter.MaskPassword(cluster1Url));
        await _jsonWriter.WritePropertyNameAsync("Cluster2");
        await _jsonWriter.WriteValueAsync(JsonExporter.MaskPassword(cluster2Url));
        await _jsonWriter.WritePropertyNameAsync("Pattern");
        await _jsonWriter.WriteValueAsync(pattern);
        await _jsonWriter.WritePropertyNameAsync("ComparisonTime");
        await _jsonWriter.WriteValueAsync(comparisonTime.ToString("yyyy-MM-dd HH:mm:ss UTC"));
        await _jsonWriter.WriteEndObjectAsync();

        await _jsonWriter.FlushAsync();
    }

    public void SetSummary(int totalKeysScanned, int matchingKeysCount, int mismatchedKeysCount, 
        int missingInCluster1Count, int missingInCluster2Count)
    {
        _totalKeysScanned = totalKeysScanned;
        _matchingKeysCount = matchingKeysCount;
        _mismatchedKeysCount = mismatchedKeysCount;
        _missingInCluster1Count = missingInCluster1Count;
        _missingInCluster2Count = missingInCluster2Count;
    }

    public async Task WriteMismatchAsync(KeyMismatch mismatch)
    {
        if (!_mismatchesStarted)
        {
            await _jsonWriter.WritePropertyNameAsync("Mismatches");
            await _jsonWriter.WriteStartArrayAsync();
            _mismatchesStarted = true;
        }

        await _jsonWriter.WriteStartObjectAsync();
        
        await _jsonWriter.WritePropertyNameAsync("Key");
        await _jsonWriter.WriteValueAsync(mismatch.Key);
        
        await _jsonWriter.WritePropertyNameAsync("Reason");
        await _jsonWriter.WriteValueAsync(GetReasonText(mismatch.MismatchType));
        
        // Write different paths if available (for ValueDifferent type)
        if (mismatch.DifferentPaths.Count > 0)
        {
            await _jsonWriter.WritePropertyNameAsync("DifferentPaths");
            await _jsonWriter.WriteStartArrayAsync();
            foreach (var path in mismatch.DifferentPaths)
            {
                await _jsonWriter.WriteValueAsync(path);
            }
            await _jsonWriter.WriteEndArrayAsync();
        }
        
        await _jsonWriter.WriteEndObjectAsync();
    }

    private static string GetReasonText(MismatchType type)
    {
        return type switch
        {
            MismatchType.MissingInCluster2 => "Missing in Cluster 2",
            MismatchType.ValueDifferent => "Value Different",
            MismatchType.MissingInCluster1 => "Missing in Cluster 1",
            _ => type.ToString()
        };
    }

    public async Task FlushAsync()
    {
        await _jsonWriter.FlushAsync();
        await _writer.FlushAsync();
    }

    public async ValueTask DisposeAsync()
    {
        // Close mismatches array
        if (_mismatchesStarted)
        {
            await _jsonWriter.WriteEndArrayAsync(); // ]
        }
        else
        {
            // Write empty mismatches array if none were written
            await _jsonWriter.WritePropertyNameAsync("Mismatches");
            await _jsonWriter.WriteStartArrayAsync();
            await _jsonWriter.WriteEndArrayAsync();
        }

        // Write summary at the end
        await _jsonWriter.WritePropertyNameAsync("Summary");
        await _jsonWriter.WriteStartObjectAsync();
        await _jsonWriter.WritePropertyNameAsync("TotalKeysScanned");
        await _jsonWriter.WriteValueAsync(_totalKeysScanned);
        await _jsonWriter.WritePropertyNameAsync("MatchingKeysCount");
        await _jsonWriter.WriteValueAsync(_matchingKeysCount);
        await _jsonWriter.WritePropertyNameAsync("MismatchedKeysCount");
        await _jsonWriter.WriteValueAsync(_mismatchedKeysCount);
        await _jsonWriter.WritePropertyNameAsync("MissingInCluster1Count");
        await _jsonWriter.WriteValueAsync(_missingInCluster1Count);
        await _jsonWriter.WritePropertyNameAsync("MissingInCluster2Count");
        await _jsonWriter.WriteValueAsync(_missingInCluster2Count);
        await _jsonWriter.WriteEndObjectAsync();

        await _jsonWriter.WriteEndObjectAsync(); // }
        await _jsonWriter.FlushAsync();
        
        _jsonWriter.Close();
        await _writer.DisposeAsync();
    }
}
