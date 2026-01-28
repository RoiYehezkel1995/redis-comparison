using System.Diagnostics;
using RedisCompare.Export;
using RedisCompare.Models;
using StackExchange.Redis;

namespace RedisCompare.Services;

public class RedisComparisonService
{
    private const int BatchSize = 500;
    private const int MaxParallelism = 50; // Limit concurrent Redis operations
    private const int RetryCount = 2; // Number of retries for values that differ (to handle live data timing issues)
    private const int RetryDelayMs = 100; // Delay between retries in milliseconds
    
    private readonly RedisConnectionService _connectionService;
    private readonly JsonComparisonService _jsonComparisonService;

    public RedisComparisonService(RedisConnectionService connectionService, JsonComparisonService jsonComparisonService)
    {
        _connectionService = connectionService;
        _jsonComparisonService = jsonComparisonService;
    }

    public async Task<ComparisonSummary> CompareAsync(string pattern, string cluster1Url, string cluster2Url, string? exportPath)
    {
        var stopwatch = Stopwatch.StartNew();
        
        var summary = new ComparisonSummary();

        Console.WriteLine();
        Console.WriteLine("Scanning keys...");

        // Get all keys matching pattern from both clusters in parallel (scanning all nodes)
        var scanTask1 = ScanKeysAsync(_connectionService.Servers1!, pattern);
        var scanTask2 = ScanKeysAsync(_connectionService.Servers2!, pattern);
        
        await Task.WhenAll(scanTask1, scanTask2);
        
        var keys1 = scanTask1.Result;
        var keys2 = scanTask2.Result;

        var allKeys = keys1.Union(keys2).Distinct().ToList();
        summary.TotalKeysScanned = allKeys.Count;

        Console.WriteLine($"Found {allKeys.Count} unique keys matching pattern");
        Console.WriteLine($"  - Cluster 1: {keys1.Count} keys");
        Console.WriteLine($"  - Cluster 2: {keys2.Count} keys");
        Console.WriteLine();
        Console.WriteLine($"Comparing values (batch size: {BatchSize}, parallelism: {MaxParallelism})...");

        // Stream results directly to file to avoid memory issues
        await using var exporter = new StreamingJsonExporter(exportPath);
        summary.ExportFilePath = exporter.FilePath;
        
        await exporter.WriteHeaderAsync(cluster1Url, cluster2Url, pattern, DateTime.UtcNow);

        // Process keys in batches with parallel fetching within each batch
        var processedCount = 0;
        var totalBatches = (int)Math.Ceiling((double)allKeys.Count / BatchSize);
        var currentBatch = 0;

        for (int i = 0; i < allKeys.Count; i += BatchSize)
        {
            currentBatch++;
            var batch = allKeys.Skip(i).Take(BatchSize).ToList();

            // Use SemaphoreSlim to limit parallelism and avoid overwhelming Redis
            using var semaphore = new SemaphoreSlim(MaxParallelism);
            var tasks = batch.Select(async key =>
            {
                await semaphore.WaitAsync();
                try
                {
                    // Always fetch from both clusters to get current state
                    // (scan results may be stale due to timing)
                    var task1 = GetValueSafeAsync(_connectionService.Database1!, key);
                    var task2 = GetValueSafeAsync(_connectionService.Database2!, key);

                    await Task.WhenAll(task1, task2);

                    // Determine existence based on actual fetch result (null means key doesn't exist)
                    var existsIn1 = task1.Result != null;
                    var existsIn2 = task2.Result != null;

                    return new ComparisonItem(key, existsIn1, existsIn2, task1.Result, task2.Result);
                }
                finally
                {
                    semaphore.Release();
                }
            }).ToList();

            var results = await Task.WhenAll(tasks);

            // Process results and stream mismatches to file immediately
            // Only save: MissingInCluster2 and ValueDifferent (skip MissingInCluster1)
            foreach (var item in results)
            {
                if (!item.ExistsIn1)
                {
                    // Key missing in Cluster 1 - count but don't export
                    summary.MissingInCluster1Count++;
                }
                else if (!item.ExistsIn2)
                {
                    // Key missing in Cluster 2 - count and export
                    summary.MissingInCluster2Count++;
                    await exporter.WriteMismatchAsync(new KeyMismatch
                    {
                        Key = item.Key,
                        MismatchType = MismatchType.MissingInCluster2
                    });
                }
                else
                {
                    // Key exists in both clusters, compare values
                    var differences = _jsonComparisonService.Compare(item.Value1, item.Value2);
                    
                    if (differences.Count == 0)
                    {
                        summary.MatchingKeysCount++;
                    }
                    else
                    {
                        // Values appear different - retry to filter out timing-related false positives
                        // (live data may change between fetches from cluster 1 and cluster 2)
                        var confirmedDifferent = true;
                        var finalDifferences = differences;
                        
                        for (int retry = 0; retry < RetryCount; retry++)
                        {
                            await Task.Delay(RetryDelayMs);
                            
                            var retryTask1 = GetValueSafeAsync(_connectionService.Database1!, item.Key);
                            var retryTask2 = GetValueSafeAsync(_connectionService.Database2!, item.Key);
                            await Task.WhenAll(retryTask1, retryTask2);
                            
                            var retryDifferences = _jsonComparisonService.Compare(retryTask1.Result, retryTask2.Result);
                            if (retryDifferences.Count == 0)
                            {
                                // Values now match - was a timing issue
                                confirmedDifferent = false;
                                break;
                            }
                            finalDifferences = retryDifferences;
                        }
                        
                        if (confirmedDifferent)
                        {
                            // Values are confirmed different after retries
                            summary.MismatchedKeysCount++;
                            await exporter.WriteMismatchAsync(new KeyMismatch
                            {
                                Key = item.Key,
                                MismatchType = MismatchType.ValueDifferent,
                                DifferentPaths = finalDifferences
                            });
                        }
                        else
                        {
                            // Was a timing issue - count as matching
                            summary.MatchingKeysCount++;
                        }
                    }
                }
            }

            // Flush to disk periodically to free memory
            await exporter.FlushAsync();

            processedCount += batch.Count;
            DrawProgressBar(processedCount, allKeys.Count, currentBatch, totalBatches);
            
            // Force garbage collection periodically to free memory
            if (currentBatch % 10 == 0)
            {
                GC.Collect(0, GCCollectionMode.Optimized);
            }
        }

        // Set summary values (will be written when exporter is disposed)
        exporter.SetSummary(
            summary.TotalKeysScanned,
            summary.MatchingKeysCount,
            summary.MismatchedKeysCount,
            summary.MissingInCluster1Count,
            summary.MissingInCluster2Count);

        stopwatch.Stop();
        Console.WriteLine();
        Console.WriteLine($"Comparison completed in {stopwatch.Elapsed.TotalSeconds:F1} seconds");

        return summary;
    }

    /// <summary>
    /// Safely gets a value from Redis, handling different data types.
    /// </summary>
    private async Task<string?> GetValueSafeAsync(IDatabase database, string key)
    {
        try
        {
            // First, check the type of the key
            var keyType = await database.KeyTypeAsync(key);

            return keyType switch
            {
                RedisType.String => await GetStringValueAsync(database, key),
                RedisType.Hash => await GetHashValueAsync(database, key),
                RedisType.List => await GetListValueAsync(database, key),
                RedisType.Set => await GetSetValueAsync(database, key),
                RedisType.SortedSet => await GetSortedSetValueAsync(database, key),
                RedisType.None => null,
                _ => $"\"[Unsupported type: {keyType}]\""
            };
        }
        catch (Exception ex)
        {
            return $"\"[Error reading key: {ex.Message}]\"";
        }
    }

    private async Task<string?> GetStringValueAsync(IDatabase database, string key)
    {
        var value = await database.StringGetAsync(key);
        if (!value.HasValue) return null;
        
        var strValue = value.ToString();
        // Check if it's already valid JSON, if not wrap as string
        if (IsValidJson(strValue))
            return strValue;
        return System.Text.Json.JsonSerializer.Serialize(strValue);
    }

    private async Task<string> GetHashValueAsync(IDatabase database, string key)
    {
        var entries = await database.HashGetAllAsync(key);
        var dict = entries.ToDictionary(e => e.Name.ToString(), e => e.Value.ToString());
        return System.Text.Json.JsonSerializer.Serialize(dict);
    }

    private async Task<string> GetListValueAsync(IDatabase database, string key)
    {
        var values = await database.ListRangeAsync(key);
        var list = values.Select(v => v.ToString()).ToList();
        return System.Text.Json.JsonSerializer.Serialize(list);
    }

    private async Task<string> GetSetValueAsync(IDatabase database, string key)
    {
        var values = await database.SetMembersAsync(key);
        var set = values.Select(v => v.ToString()).OrderBy(v => v).ToList();
        return System.Text.Json.JsonSerializer.Serialize(set);
    }

    private async Task<string> GetSortedSetValueAsync(IDatabase database, string key)
    {
        var values = await database.SortedSetRangeByRankWithScoresAsync(key);
        var list = values.Select(v => new { Member = v.Element.ToString(), v.Score }).ToList();
        return System.Text.Json.JsonSerializer.Serialize(list);
    }

    private bool IsValidJson(string str)
    {
        if (string.IsNullOrWhiteSpace(str)) return false;
        str = str.Trim();
        if ((str.StartsWith("{") && str.EndsWith("}")) || 
            (str.StartsWith("[") && str.EndsWith("]")))
        {
            try
            {
                System.Text.Json.JsonDocument.Parse(str);
                return true;
            }
            catch
            {
                return false;
            }
        }
        return false;
    }

    private async Task<HashSet<string>> ScanKeysAsync(IServer[] servers, string pattern)
    {
        var allKeys = new HashSet<string>();
        
        // Scan all nodes in parallel and combine results
        var tasks = servers.Select(async server =>
        {
            var keys = new List<string>();
            await foreach (var key in server.KeysAsync(pattern: pattern, pageSize: 1000))
            {
                keys.Add(key.ToString());
            }
            return keys;
        });
        
        var results = await Task.WhenAll(tasks);
        foreach (var keys in results)
        {
            foreach (var key in keys)
            {
                allKeys.Add(key);
            }
        }
        
        return allKeys;
    }

    private void DrawProgressBar(int processed, int total, int currentBatch, int totalBatches)
    {
        var progress = (int)((double)processed / total * 100);
        const int barWidth = 30;
        var filledWidth = (int)(progress / 100.0 * barWidth);
        var emptyWidth = barWidth - filledWidth;

        Console.Write($"\r[{new string('=', filledWidth)}{new string(' ', emptyWidth)}] {progress}% ({processed:N0}/{total:N0}) Batch {currentBatch}/{totalBatches}  ");
    }
}

internal record ComparisonItem(string Key, bool ExistsIn1, bool ExistsIn2, string? Value1, string? Value2);
