using Microsoft.Extensions.Configuration;
using RedisCompare.Models;
using RedisCompare.Services;

namespace RedisCompare;

class Program
{
    static async Task<int> Main(string[] args)
    {
        var settings = LoadSettings();
        
        if (!ValidateSettings(settings))
        {
            return 1;
        }

        await RunComparisonAsync(settings);
        return 0;
    }

    private static ComparisonSettings LoadSettings()
    {
        var configuration = new ConfigurationBuilder()
            .SetBasePath(AppContext.BaseDirectory)
            .AddJsonFile("appsettings.json", optional: false, reloadOnChange: false)
            .Build();

        var settings = new ComparisonSettings();
        configuration.GetSection("RedisComparison").Bind(settings);
        
        return settings;
    }

    private static bool ValidateSettings(ComparisonSettings settings)
    {
        var isValid = true;

        if (string.IsNullOrWhiteSpace(settings.Cluster1))
        {
            Console.WriteLine("Error: Cluster1 is not configured in appsettings.json");
            isValid = false;
        }

        if (string.IsNullOrWhiteSpace(settings.Cluster2))
        {
            Console.WriteLine("Error: Cluster2 is not configured in appsettings.json");
            isValid = false;
        }

        if (string.IsNullOrWhiteSpace(settings.Pattern))
        {
            Console.WriteLine("Error: Pattern is not configured in appsettings.json");
            isValid = false;
        }

        if (!isValid)
        {
            Console.WriteLine();
            Console.WriteLine("Please configure the settings in appsettings.json:");
            Console.WriteLine("  - Cluster1: Connection string for the first Redis cluster");
            Console.WriteLine("  - Cluster2: Connection string for the second Redis cluster");
            Console.WriteLine("  - Pattern: Key pattern to match (e.g., 'myprefix:*')");
            Console.WriteLine("  - AutoExport: Set to true to automatically export results");
            Console.WriteLine("  - ExportPath: Optional file path for export (leave empty for auto-generated name)");
        }

        return isValid;
    }

    private static async Task RunComparisonAsync(ComparisonSettings settings)
    {
        PrintHeader(settings);

        using var connectionService = new RedisConnectionService();
        
        if (!await connectionService.ConnectAsync(settings.Cluster1, settings.Cluster2))
        {
            Console.WriteLine("Failed to connect to Redis clusters. Exiting.");
            return;
        }

        var jsonComparisonService = new JsonComparisonService();
        var comparisonService = new RedisComparisonService(connectionService, jsonComparisonService);

        // Export path from settings (null if empty)
        var exportPath = string.IsNullOrWhiteSpace(settings.ExportPath) ? null : settings.ExportPath;
        
        // Results are streamed directly to file during comparison
        var summary = await comparisonService.CompareAsync(settings.Pattern, settings.Cluster1, settings.Cluster2, exportPath);
        
        summary.PrintSummary();

        if (summary.HasMismatches)
        {
            Console.WriteLine();
            Console.WriteLine($"Report exported to: {summary.ExportFilePath}");
        }
        else
        {
            Console.WriteLine();
            Console.WriteLine("All keys match!");
        }
    }

    private static void PrintHeader(ComparisonSettings settings)
    {
        Console.WriteLine();
        Console.WriteLine("Redis Cluster Comparison");
        Console.WriteLine("========================");
        Console.WriteLine($"Cluster 1: {MaskPassword(settings.Cluster1)}");
        Console.WriteLine($"Cluster 2: {MaskPassword(settings.Cluster2)}");
        Console.WriteLine($"Pattern: {settings.Pattern}");
    }

    private static string MaskPassword(string connectionString)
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
