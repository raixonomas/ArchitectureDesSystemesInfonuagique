using System.Globalization;
using System.Text.Json;
using Confluent.Kafka;
using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;
using MongoDB.Driver;

// JSON attendu : {"machineId":"M12","temperature":71.3,"stage":"reception",
//                 "status":"running","timestamp":"2026-12-13T14:05:03Z"}
public record MachineEvent(
    string MachineId, double Temperature, string Stage, string Status, DateTime Timestamp);

public class OffsetDoc
{
    [BsonId] public string Id { get; set; } = "";
    public long LastOffset { get; set; }
}

public class MachineWorker
{
    private const int MaxBatch = 500;
    private const int MaxRetries = 5;
    private static readonly TimeSpan MaxWait = TimeSpan.FromSeconds(1);
    private static readonly JsonSerializerOptions Json = new() { PropertyNameCaseInsensitive = true };

    private readonly string _topic;
    private readonly IMongoClient _client;
    private readonly IMongoCollection<BsonDocument> _stats;
    private readonly IMongoCollection<OffsetDoc> _offsets;

    private record Item(string PartKey, long Offset, MachineEvent? Event);

    public MachineWorker(string mongoUri, string topic)
    {
        _topic = topic;
        _client = new MongoClient(mongoUri);
        var db = _client.GetDatabase("usine");
        _stats = db.GetCollection<BsonDocument>("stats");
        _offsets = db.GetCollection<OffsetDoc>("offsets");
    }

    public async Task RunAsync(string bootstrap, string groupId, CancellationToken ct)
    {
        var cfg = new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = groupId,
            EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
            SessionTimeoutMs = 10000
        };

        using var consumer = new ConsumerBuilder<string, string>(cfg)
            .SetPartitionsAssignedHandler((_, p) =>
                Console.WriteLine($"[{Environment.MachineName}] assigné : {string.Join(",", p.Select(x => x.Partition.Value))}"))
            .SetPartitionsRevokedHandler((_, p) =>
                Console.WriteLine($"[{Environment.MachineName}] retiré : {string.Join(",", p.Select(x => x.Partition.Value))}"))
            .SetErrorHandler((_, e) => Console.WriteLine($"[kafka] {e.Reason}"))
            .Build();

        consumer.Subscribe(_topic);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var batch = ReadBatch(consumer, ct);
                if (batch.Count == 0) continue;

                var items = batch.Select(ToItem).ToList();
                await ProcessWithRetryAsync(items);

                var toCommit = batch
                    .GroupBy(m => m.TopicPartition)
                    .Select(g => new TopicPartitionOffset(g.Key, g.Max(m => m.Offset.Value) + 1));
                try { consumer.Commit(toCommit); }
                catch (KafkaException e)
                {
                    Console.WriteLine($"[kafka] commit ignoré : {e.Error.Reason}");
                }
            }
        }
        finally
        {
            consumer.Close();
        }
    }

    private List<ConsumeResult<string, string>> ReadBatch(
        IConsumer<string, string> consumer, CancellationToken ct)
    {
        var batch = new List<ConsumeResult<string, string>>();
        var deadline = DateTime.UtcNow + MaxWait;

        while (batch.Count < MaxBatch && !ct.IsCancellationRequested)
        {
            var remaining = deadline - DateTime.UtcNow;
            if (remaining <= TimeSpan.Zero) break;
            try
            {
                var r = consumer.Consume(remaining);
                if (r is null || r.IsPartitionEOF) continue;
                batch.Add(r);
            }
            catch (ConsumeException e)
            {
                Console.WriteLine($"[kafka] consume : {e.Error.Reason}");
            }
        }
        return batch; 
    }

    private Item ToItem(ConsumeResult<string, string> m)
    {
        MachineEvent? e = null;
        try { e = JsonSerializer.Deserialize<MachineEvent>(m.Message.Value, Json); }
        catch (JsonException)
        {
            Console.WriteLine($"[worker] message invalide {m.TopicPartitionOffset}");
        }
        return new Item($"{m.Topic}:{m.Partition.Value}", m.Offset.Value, e);
    }

    private async Task ProcessWithRetryAsync(List<Item> items)
    {
        for (var attempt = 1; ; attempt++)
        {
            try { await ProcessBatchAsync(items); return; }
            catch (Exception ex) when (attempt < MaxRetries)
            {
                Console.WriteLine($"[mongo] erreur (essai {attempt}/{MaxRetries}) : {ex.Message}");
                await Task.Delay(TimeSpan.FromSeconds(attempt));
            }
        }
    }

    private async Task ProcessBatchAsync(List<Item> items)
    {
        using var session = await _client.StartSessionAsync();

        await session.WithTransactionAsync(async (s, ct) =>
        {
            var ids = items.Select(i => i.PartKey).Distinct().ToList();
            var marks = (await _offsets
                    .Find(s, Builders<OffsetDoc>.Filter.In(o => o.Id, ids))
                    .ToListAsync(ct))
                .ToDictionary(o => o.Id, o => o.LastOffset);

            var fresh = items.Where(i => i.Offset > marks.GetValueOrDefault(i.PartKey, -1L)).ToList();
            if (fresh.Count == 0) return true;

            var agg = new Dictionary<string, Agg>();
            foreach (var i in fresh.Where(i => i.Event is not null))
            {
                var e = i.Event!;
                var ts = e.Timestamp.ToUniversalTime();
                var window = new DateTime(ts.Year, ts.Month, ts.Day, ts.Hour, ts.Minute, 0, DateTimeKind.Utc);
                var key = $"{e.MachineId}:{window.ToString("yyyy-MM-dd'T'HH':'mm", CultureInfo.InvariantCulture)}";

                if (!agg.TryGetValue(key, out var a))
                    agg[key] = a = new Agg(e.MachineId, window, e.Temperature);
                a.Add(e);
            }

            if (agg.Count > 0)
            {
                var ops = agg.Select(kv => BuildUpsert(kv.Key, kv.Value)).ToList();
                await _stats.BulkWriteAsync(s, ops, new BulkWriteOptions { IsOrdered = false }, ct);
            }

            var newMarks = fresh
                .GroupBy(i => i.PartKey)
                .Select(g => new UpdateOneModel<OffsetDoc>(
                    Builders<OffsetDoc>.Filter.Eq(o => o.Id, g.Key),
                    Builders<OffsetDoc>.Update.Max(o => o.LastOffset, g.Max(i => i.Offset)))
                { IsUpsert = true });
            await _offsets.BulkWriteAsync(s, newMarks, cancellationToken: ct);

            return true;
        });
    }

    private static string Safe(string? s) =>
        string.IsNullOrEmpty(s) ? "unknown" : s.Replace('.', '_').Replace('$', '_');

    private static UpdateOneModel<BsonDocument> BuildUpsert(string id, Agg a)
    {
        var u = Builders<BsonDocument>.Update;
        var updates = new List<UpdateDefinition<BsonDocument>>
        {
            u.Inc("count", a.Count),
            u.Inc("sum_temp", a.Sum),
            u.Min("min_temp", a.Min),
            u.Max("max_temp", a.Max),
            u.SetOnInsert("machine_id", a.MachineId),
            u.SetOnInsert("window", a.Window)
        };
        foreach (var (k, v) in a.Status) updates.Add(u.Inc($"status_counts.{k}", v));
        foreach (var (k, v) in a.Stage) updates.Add(u.Inc($"stage_counts.{k}", v));

        return new UpdateOneModel<BsonDocument>(
            Builders<BsonDocument>.Filter.Eq("_id", id), u.Combine(updates))
        { IsUpsert = true };
    }

    private class Agg
    {
        public string MachineId { get; }
        public DateTime Window { get; }
        public int Count;
        public double Sum, Min, Max;
        public Dictionary<string, int> Status { get; } = new();
        public Dictionary<string, int> Stage { get; } = new();

        public Agg(string machineId, DateTime window, double firstTemp)
        { MachineId = machineId; Window = window; Min = Max = firstTemp; }

        public void Add(MachineEvent e)
        {
            Count++;
            Sum += e.Temperature;
            Min = Math.Min(Min, e.Temperature);
            Max = Math.Max(Max, e.Temperature);
            var st = Safe(e.Status); var sg = Safe(e.Stage);
            Status[st] = Status.GetValueOrDefault(st) + 1;
            Stage[sg] = Stage.GetValueOrDefault(sg) + 1;
        }
    }
}