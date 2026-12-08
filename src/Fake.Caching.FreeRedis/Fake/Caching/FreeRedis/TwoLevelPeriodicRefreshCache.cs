using System.Collections.Concurrent;
using System.Text.Json.Serialization;
using FreeRedis;
using Microsoft.Extensions.Caching.Memory;

namespace Fake.Caching.FreeRedis;

/// <summary>
/// 两级字典缓存：本地 Memory + Redis。容忍短暂不一致；本地过期时回源刷新。
/// Redis 侧只新增/修改、不主动删除。勿缓存过大对象以免 OOM。
/// </summary>
public abstract class TwoLevelPeriodicRefreshCache<TKey, TValue>
    where TKey : notnull
    where TValue : class
{
    private readonly IMemoryCache _memoryCache;
    private readonly IRedisClient _redis;

    private const string ConcurrentKey = "ConcurrentKey";

    private readonly ConcurrentDictionary<string, SemaphoreSlim> _semaphoreDict = new()
    {
        [ConcurrentKey] = new SemaphoreSlim(10, 10)
    };

    protected TwoLevelPeriodicRefreshCache(IRedisClient redis, IMemoryCache? memoryCache = null)
    {
        _redis = redis;
        _memoryCache = memoryCache ?? new MemoryCache(new MemoryCacheOptions
        {
            CompactionPercentage = 0.75
        });
    }

    protected abstract string BuildRedisKey(TKey key);
    protected abstract TimeSpan RedisExpire { get; }
    protected virtual TimeSpan LocalExpire => RedisExpire.Divide(2);
    protected abstract TimeSpan MissingKeySetNullRedisExpire { get; }
    protected virtual TimeSpan MissingKeySetNullLocalExpire => MissingKeySetNullRedisExpire.Divide(2);

    protected abstract ValueTask<TValue?> LoadAsync(TKey key);
    protected abstract ValueTask<Dictionary<TKey, TValue>> LoadAsync(HashSet<TKey> keys);

    /// <summary>同一 key 最多并行 1 个加载。</summary>
    public async ValueTask<TValue?> SafeGetAsync(TKey key)
    {
        var k = key.ToString()!;
        var semaphore = _semaphoreDict.GetOrAdd(k, _ => new SemaphoreSlim(1, 1));
        await semaphore.WaitAsync();
        try
        {
            return await GetAsync(key);
        }
        finally
        {
            semaphore.Release();
            _semaphoreDict.TryRemove(k, out _);
        }
    }

    /// <summary>批量获取；全局最多 10 个并发批量访问。</summary>
    public async ValueTask<IReadOnlyDictionary<TKey, TValue>> SafeGetBatchAsync(HashSet<TKey> keys)
    {
        var semaphore = _semaphoreDict[ConcurrentKey];
        await semaphore.WaitAsync();
        try
        {
            return await GetBatchAsync(keys);
        }
        finally
        {
            semaphore.Release();
        }
    }

    private async ValueTask<TValue?> GetAsync(TKey key)
    {
        var localEntry = GetLocal(key);
        if (localEntry != null)
        {
            if (localEntry.HasExpire)
                return await RefreshForDbAsync(key);

            return localEntry.Data;
        }

        var redisEntry = await GetRedisAsync(key);
        if (redisEntry != null)
        {
            SetLocal(key, redisEntry, redisEntry.Data == null
                ? MissingKeySetNullLocalExpire
                : LocalExpire);
            return redisEntry.Data;
        }

        var dbValue = await LoadAsync(key);
        if (dbValue != null)
        {
            SetLocal(key, CacheEntry.Create(dbValue, LocalExpire));
            await SetRedisAsync(key, dbValue, LocalExpire);
            return dbValue;
        }

        SetLocal(key, CacheEntry.CreateEmpty(MissingKeySetNullLocalExpire));
        await SetRedisAsync(key, null, cacheExpire: MissingKeySetNullRedisExpire);
        return null;
    }

    private async ValueTask<TValue?> RefreshForDbAsync(TKey key)
    {
        var dbValue = await LoadAsync(key);
        if (dbValue != null)
        {
            SetLocal(key, CacheEntry.Create(dbValue, LocalExpire));
            await SetRedisAsync(key, dbValue);
        }

        var redisValue = await GetRedisAsync(key);
        if (redisValue != null)
        {
            SetLocal(key, redisValue, redisValue.Data == null
                ? MissingKeySetNullLocalExpire
                : LocalExpire);
            return redisValue.Data;
        }

        SetLocal(key, CacheEntry.CreateEmpty(MissingKeySetNullLocalExpire));
        await SetRedisAsync(key, null, cacheExpire: MissingKeySetNullRedisExpire);
        return null;
    }

    private async ValueTask<Dictionary<TKey, TValue>> OnlyLocalMissKeyAsync(List<TKey> keys)
    {
        var resultDict = new Dictionary<TKey, TValue>();
        var redisMissKeys = new HashSet<TKey>();
        var localMissKeyArray = keys.ToArray();
        var redisValues = await MGetRedisAsync(keys);
        for (var i = 0; i < redisValues.Length; i++)
        {
            var entry = redisValues[i];
            if (entry == null)
            {
                redisMissKeys.Add(localMissKeyArray[i]);
                continue;
            }

            if (entry.Data != null)
                resultDict.Add(localMissKeyArray[i], entry.Data);

            SetLocal(localMissKeyArray[i], entry, entry.Data == null
                ? MissingKeySetNullLocalExpire
                : LocalExpire);
        }

        if (redisMissKeys.Count == 0)
            return resultDict;

        var dbValueDict = await LoadAsync(redisMissKeys);
        if (dbValueDict.Count > 0)
        {
            foreach (var kv in dbValueDict)
                resultDict.Add(kv.Key, kv.Value);

            MSetLocal(dbValueDict!, LocalExpire);
            await MSetRedisAsync(dbValueDict!, cacheExpire: RedisExpire);
        }

        if (dbValueDict.Count == redisMissKeys.Count)
            return resultDict;

        var dbMissKeys = redisMissKeys.Except(dbValueDict.Keys)
            .ToDictionary(x => x, _ => CacheEntry.CreateEmpty(MissingKeySetNullLocalExpire));
        MSetLocal(dbMissKeys, MissingKeySetNullLocalExpire);
        await MSetRedisAsync(dbMissKeys, cacheExpire: MissingKeySetNullRedisExpire);
        return resultDict;
    }

    private async ValueTask<Dictionary<TKey, TValue>> OnlyLocalExpireKeyAsync(List<TKey> keys)
    {
        var resultDict = new Dictionary<TKey, TValue>();
        var dbValueDict = await LoadAsync(keys.ToHashSet());
        foreach (var kv in dbValueDict)
            resultDict.Add(kv.Key, kv.Value);

        if (dbValueDict.Count == keys.Count)
        {
            MSetLocal(dbValueDict!, LocalExpire);
            await MSetRedisAsync(dbValueDict!, RedisExpire);
            return resultDict;
        }

        var nullValueSetDict = new Dictionary<TKey, CacheEntry>();
        var dbMissKeys = keys.Except(dbValueDict.Keys).ToList();
        var dbMissKeyArray = dbMissKeys.ToArray();
        var redisValues = await MGetRedisAsync(dbMissKeys);
        for (var i = 0; i < redisValues.Length; i++)
        {
            var entry = redisValues[i];
            if (entry == null)
            {
                nullValueSetDict.Add(dbMissKeyArray[i], CacheEntry.CreateEmpty(MissingKeySetNullLocalExpire));
                continue;
            }

            if (entry.Data != null)
                resultDict.Add(dbMissKeyArray[i], entry.Data);

            SetLocal(dbMissKeyArray[i], entry, entry.Data == null
                ? MissingKeySetNullLocalExpire
                : LocalExpire);
        }

        if (nullValueSetDict.Count > 0)
        {
            MSetLocal(nullValueSetDict, MissingKeySetNullLocalExpire);
            await MSetRedisAsync(nullValueSetDict, cacheExpire: MissingKeySetNullRedisExpire);
        }

        return resultDict;
    }

    private async ValueTask<IReadOnlyDictionary<TKey, TValue>> GetBatchAsync(HashSet<TKey> keys)
    {
        if (keys.Count == 0)
            return EmptyDict;

        var localEntries = MGetLocal(keys);
        var expireKeys = localEntries.Where(x => x.Value.HasExpire).Select(x => x.Key).ToList();
        var localMissKeys = keys.Except(localEntries.Keys).ToList();
        var resultDict = localEntries
            .Where(x => !x.Value.HasExpire && x.Value.Data != null)
            .ToDictionary(x => x.Key, y => y.Value.Data!);

        if (expireKeys.Count == 0 && localMissKeys.Count == 0)
            return resultDict;

        if (expireKeys.Count == 0 && localMissKeys.Count > 0)
        {
            var loadDict = await OnlyLocalMissKeyAsync(localMissKeys);
            foreach (var kv in loadDict)
                resultDict.Add(kv.Key, kv.Value);
            return resultDict;
        }

        if (expireKeys.Count > 0 && localMissKeys.Count == 0)
        {
            var loadDict = await OnlyLocalExpireKeyAsync(expireKeys);
            foreach (var kv in loadDict)
                resultDict.Add(kv.Key, kv.Value);
            return resultDict;
        }

        var redisMissKeys = new List<TKey>();
        var localMissKeyArray = localMissKeys.ToArray();
        var redisValues = await MGetRedisAsync(localMissKeys);
        for (var i = 0; i < redisValues.Length; i++)
        {
            var entry = redisValues[i];
            if (entry == null)
            {
                redisMissKeys.Add(localMissKeyArray[i]);
                continue;
            }

            if (entry.Data != null)
                resultDict.Add(localMissKeyArray[i], entry.Data);

            SetLocal(localMissKeyArray[i], entry, entry.Data == null
                ? MissingKeySetNullLocalExpire
                : LocalExpire);
        }

        var unionKeys = new HashSet<TKey>(redisMissKeys.Count + expireKeys.Count);
        unionKeys.UnionWith(redisMissKeys);
        unionKeys.UnionWith(expireKeys);
        var dbValueDict = await LoadAsync(unionKeys);

        if (dbValueDict.Count > 0)
        {
            foreach (var kv in dbValueDict)
                resultDict.Add(kv.Key, kv.Value);

            MSetLocal(dbValueDict!, LocalExpire);
            await MSetRedisAsync(dbValueDict!, RedisExpire);
        }

        if (dbValueDict.Count == unionKeys.Count)
            return resultDict;

        var nullValueSetDict = new Dictionary<TKey, CacheEntry>();
        var dbMissingKeys = redisMissKeys.Except(dbValueDict.Keys).ToList();
        if (dbMissingKeys.Count > 0)
        {
            foreach (var key in dbMissingKeys)
                nullValueSetDict.Add(key, CacheEntry.CreateEmpty(MissingKeySetNullLocalExpire));
        }

        var expireKeysNotInDb = expireKeys.Except(dbValueDict.Keys).ToList();
        if (expireKeysNotInDb.Count > 0)
        {
            redisValues = await MGetRedisAsync(expireKeysNotInDb);
            for (var i = 0; i < redisValues.Length; i++)
            {
                var entry = redisValues[i];
                if (entry == null)
                {
                    nullValueSetDict.Add(expireKeysNotInDb[i], CacheEntry.CreateEmpty(MissingKeySetNullLocalExpire));
                    continue;
                }

                if (entry.Data != null)
                    resultDict.Add(expireKeysNotInDb[i], entry.Data);

                SetLocal(expireKeysNotInDb[i], entry, entry.Data == null
                    ? MissingKeySetNullLocalExpire
                    : LocalExpire);
            }
        }

        if (nullValueSetDict.Count > 0)
        {
            MSetLocal(nullValueSetDict, MissingKeySetNullLocalExpire);
            await MSetRedisAsync(nullValueSetDict, MissingKeySetNullRedisExpire);
        }

        return resultDict;
    }

    #region store helpers

    private static readonly IReadOnlyDictionary<TKey, TValue> EmptyDict =
        new Dictionary<TKey, TValue>(0);

    private async ValueTask<CacheEntry?> GetRedisAsync(TKey key)
        => await _redis.GetAsync<CacheEntry?>(BuildRedisKey(key));

    private async ValueTask<CacheEntry?[]> MGetRedisAsync(List<TKey> keys)
    {
        if (keys.Count == 1)
            return [await GetRedisAsync(keys[0])];

        var redisKeys = keys.Select(BuildRedisKey).ToArray();
        return await _redis.MGetAsync<CacheEntry?>(redisKeys);
    }

    private CacheEntry? GetLocal(TKey key)
        => _memoryCache.Get<CacheEntry>(key);

    private Dictionary<TKey, CacheEntry> MGetLocal(HashSet<TKey> keys)
    {
        var result = new Dictionary<TKey, CacheEntry>();
        foreach (var k in keys)
        {
            if (_memoryCache.TryGetValue<CacheEntry>(k, out var entry))
                result.Add(k, entry!);
        }

        return result;
    }

    private Task MSetRedisAsync(Dictionary<TKey, TValue?> dict, TimeSpan? expire = null, TimeSpan? cacheExpire = null)
        => MSetRedisAsync(dict.ToDictionary(x => x.Key, y => CacheEntry.Create(y.Value, expire)), cacheExpire);

    private async Task MSetRedisAsync(Dictionary<TKey, CacheEntry> dict, TimeSpan? cacheExpire = null)
    {
        var setDict = dict.ToDictionary(x => BuildRedisKey(x.Key), y => y.Value);
        await _redis.MSetAsync(setDict);

        if (!cacheExpire.HasValue || cacheExpire.Value.TotalSeconds <= 0.0d)
            return;

        foreach (var k in setDict.Keys)
            await _redis.ExpireAsync(k, cacheExpire.Value);
    }

    private Task SetRedisAsync(TKey key, TValue? value, TimeSpan? expire = null, TimeSpan? cacheExpire = null)
    {
        cacheExpire = cacheExpire?.TotalSeconds > 0.0 ? cacheExpire : TimeSpan.FromSeconds(-1);
        return _redis.SetAsync(BuildRedisKey(key), CacheEntry.Create(value, expire), cacheExpire.Value);
    }

    private void MSetLocal(Dictionary<TKey, TValue?> dict, TimeSpan? expire = null, TimeSpan? cacheExpire = null)
        => MSetLocal(dict.ToDictionary(x => x.Key, y => CacheEntry.Create(y.Value, expire)), null, cacheExpire);

    private void MSetLocal(Dictionary<TKey, CacheEntry> dict, TimeSpan? expire = null, TimeSpan? cacheExpire = null)
    {
        foreach (var kv in dict)
            SetLocal(kv.Key, kv.Value, expire, cacheExpire);
    }

    private void SetLocal(TKey key, CacheEntry entry, TimeSpan? expire = null, TimeSpan? cacheExpire = null)
    {
        if (expire.HasValue)
            entry.SetExpire(expire.Value);

        _memoryCache.Set(key, entry, cacheExpire?.TotalSeconds > 0.0d
            ? new MemoryCacheEntryOptions { AbsoluteExpirationRelativeToNow = cacheExpire }
            : null);
    }

    #endregion

    private sealed class CacheEntry
    {
        private static readonly DateTime NoExpire = DateTime.MaxValue;
        public TValue? Data { get; set; }

        [JsonIgnore]
        public DateTime Expire { get; set; }

        [JsonIgnore]
        public bool HasExpire => Expire < DateTime.Now;

        public static CacheEntry Create(TValue? data, TimeSpan? expire = null) => new()
        {
            Data = data,
            Expire = expire.HasValue ? DateTime.Now.Add(expire.Value) : NoExpire
        };

        public static CacheEntry CreateEmpty(TimeSpan expire) => new()
        {
            Data = null,
            Expire = DateTime.Now.Add(expire)
        };

        public void SetExpire(TimeSpan expire) => Expire = DateTime.Now.Add(expire);
    }
}
