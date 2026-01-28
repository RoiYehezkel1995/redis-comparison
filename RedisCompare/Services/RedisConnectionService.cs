using StackExchange.Redis;

namespace RedisCompare.Services;

public class RedisConnectionService : IDisposable
{
    private ConnectionMultiplexer? _connection1;
    private ConnectionMultiplexer? _connection2;
    
    public IDatabase? Database1 { get; private set; }
    public IDatabase? Database2 { get; private set; }
    
    public IServer[]? Servers1 { get; private set; }
    public IServer[]? Servers2 { get; private set; }

    public async Task<bool> ConnectAsync(string cluster1Url, string cluster2Url)
    {
        try
        {
            Console.WriteLine($"Connecting to Cluster 1: {MaskPassword(cluster1Url)}");
            _connection1 = await ConnectionMultiplexer.ConnectAsync(ParseConnectionString(cluster1Url));
            Database1 = _connection1.GetDatabase();
            Servers1 = _connection1.GetEndPoints()
                .Select(ep => _connection1.GetServer(ep))
                .ToArray();
            Console.WriteLine($"  Connected successfully to {Servers1.Length} node(s).");

            Console.WriteLine($"Connecting to Cluster 2: {MaskPassword(cluster2Url)}");
            _connection2 = await ConnectionMultiplexer.ConnectAsync(ParseConnectionString(cluster2Url));
            Database2 = _connection2.GetDatabase();
            Servers2 = _connection2.GetEndPoints()
                .Select(ep => _connection2.GetServer(ep))
                .ToArray();
            Console.WriteLine($"  Connected successfully to {Servers2.Length} node(s).");

            return true;
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error connecting to Redis: {ex.Message}");
            return false;
        }
    }

    private static ConfigurationOptions ParseConnectionString(string connectionString)
    {
        // Handle redis:// URL format
        if (connectionString.StartsWith("redis://", StringComparison.OrdinalIgnoreCase))
        {
            var uri = new Uri(connectionString);
            var options = new ConfigurationOptions
            {
                EndPoints = { { uri.Host, uri.Port > 0 ? uri.Port : 6379 } },
                AbortOnConnectFail = false,
                ConnectTimeout = 10000,
                SyncTimeout = 10000,
                AllowAdmin = true // Required for SCAN command
            };

            // Handle password in URL (redis://:password@host:port)
            if (!string.IsNullOrEmpty(uri.UserInfo))
            {
                var userInfo = uri.UserInfo;
                if (userInfo.StartsWith(":"))
                {
                    options.Password = Uri.UnescapeDataString(userInfo.Substring(1));
                }
                else if (userInfo.Contains(":"))
                {
                    options.Password = Uri.UnescapeDataString(userInfo.Split(':')[1]);
                }
            }

            return options;
        }

        // Handle StackExchange.Redis connection string format
        var config = ConfigurationOptions.Parse(connectionString);
        config.AbortOnConnectFail = false;
        config.ConnectTimeout = 10000;
        config.SyncTimeout = 10000;
        config.AllowAdmin = true;
        return config;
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

    public void Dispose()
    {
        _connection1?.Dispose();
        _connection2?.Dispose();
    }
}
