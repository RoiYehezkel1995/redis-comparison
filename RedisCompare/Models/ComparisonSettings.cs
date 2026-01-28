namespace RedisCompare.Models;

public class ComparisonSettings
{
    public string Cluster1 { get; set; } = string.Empty;
    public string Cluster2 { get; set; } = string.Empty;
    public string Pattern { get; set; } = string.Empty;
    public bool AutoExport { get; set; } = false;
    public string? ExportPath { get; set; }
}
