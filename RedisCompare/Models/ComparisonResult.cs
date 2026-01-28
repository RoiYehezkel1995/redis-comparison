namespace RedisCompare.Models;

/// <summary>
/// Lightweight summary of comparison results (no mismatch data stored in memory).
/// </summary>
public class ComparisonSummary
{
    public int TotalKeysScanned { get; set; }
    public int MatchingKeysCount { get; set; }
    public int MismatchedKeysCount { get; set; }
    public int MissingInCluster1Count { get; set; }
    public int MissingInCluster2Count { get; set; }
    public string? ExportFilePath { get; set; }

    public bool HasMismatches => MismatchedKeysCount > 0 || MissingInCluster1Count > 0 || MissingInCluster2Count > 0;

    public void PrintSummary()
    {
        Console.WriteLine();
        Console.WriteLine("Results:");
        Console.WriteLine("--------");
        Console.WriteLine($"Total keys scanned: {TotalKeysScanned:N0}");
        Console.WriteLine($"Matching: {MatchingKeysCount:N0}");
        Console.WriteLine($"Mismatched: {MismatchedKeysCount:N0}");
        Console.WriteLine($"Missing in Cluster 1: {MissingInCluster1Count:N0}");
        Console.WriteLine($"Missing in Cluster 2: {MissingInCluster2Count:N0}");
    }
}
