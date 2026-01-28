namespace RedisCompare.Models;

public enum MismatchType
{
    ValueDifferent,
    MissingInCluster1,
    MissingInCluster2
}

public class KeyMismatch
{
    public string Key { get; set; } = string.Empty;
    public MismatchType MismatchType { get; set; }
    
    /// <summary>
    /// For ValueDifferent: the specific JSON path(s) that differ
    /// </summary>
    public List<string> DifferentPaths { get; set; } = new();
}
