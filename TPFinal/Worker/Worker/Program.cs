using System.Runtime.InteropServices;

static string Env(string key, string def) =>
    Environment.GetEnvironmentVariable(key) is { Length: > 0 } v ? v : def;

var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

// Docker envoie SIGTERM lors d'un "docker stop"
using var sigterm = PosixSignalRegistration.Create(PosixSignal.SIGTERM, ctx =>
{
    ctx.Cancel = true;   // empêche l'arrêt brutal : on laisse RunAsync finir
    cts.Cancel();
});

var worker = new MachineWorker(
    mongoUri: Env("MONGO_URI", "mongodb://mongo:27017/?replicaSet=rs0"),
    topic: Env("KAFKA_TOPIC", "machine-events"));

Console.WriteLine($"[{Environment.MachineName}] démarrage");
await worker.RunAsync(
    bootstrap: Env("KAFKA_BOOTSTRAP", "kafka:9092"),
    groupId: Env("KAFKA_GROUP_ID", "workers-machines"),
    ct: cts.Token);
Console.WriteLine($"[{Environment.MachineName}] arrêté proprement");