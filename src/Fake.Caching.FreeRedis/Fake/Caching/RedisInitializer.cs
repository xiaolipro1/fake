using Fake.Json;
using FreeRedis;
using Microsoft.Extensions.Configuration;

namespace Fake.Caching;

public class RedisInitializer(IConfiguration configuration, IFakeJsonSerializer jsonSerializer) : IRedisInitializer
{
    public RedisClient Initialize()
    {
        var section = configuration.GetSection("Redis");
        // 兼容：Redis: [ {...} ] 多节点；或单对象 Redis: { Host, Password, ... }
        var options = section.Get<ConnectionStringBuilder[]>();
        if (options == null || options.Length == 0)
        {
            var single = section.Get<ConnectionStringBuilder>();
            if (single != null)
                options = [single];
        }

        if (options == null || options.Length == 0)
            throw new FakeException("未找到Redis配置，请检查配置文件中是否包含名为 Redis 的节点");

        var client = new RedisClient(options);
        client.Serialize = obj => jsonSerializer.Serialize(obj);
        client.Deserialize = (data, type) => jsonSerializer.Deserialize(data, type);
        return client;
    }
}
