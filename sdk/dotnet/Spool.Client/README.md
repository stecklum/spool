# Spool.Client

Typisierter .NET-Client für die HTTP-API `/v1` des SPOOL-Brokers. Das Paket setzt .NET 10 voraus.

```sh
dotnet add package Spool.Client --version 1.0.0-rc.1
```

Für den Release-Kandidaten aus einem lokalen Feed gib das Verzeichnis des erzeugten Pakets beim Restore an. NuGet muss zusätzlich die Abhängigkeiten von `nuget.org` auflösen können.

## Verbindung und Publish

Richte auf dem Broker einen Namespace, die Queue `jobs` und einen Anwendungsschlüssel mit Publish- und Consume-Rechten ein. Verwende im Betrieb die HTTPS-Adresse des Brokers. Das Beispiel liest den Schlüssel aus der Prozessumgebung. Alternativ unterstützt `OAuth2CredentialProvider` das Client-Credentials-Verfahren mit einem OAuth2-Token-Endpunkt und `ICredentialProvider` die Übergabe eines bereits beschafften Access-Tokens. Der Bootstrap-Token ist für `SpoolAdministrationClient` vorgesehen.

```csharp
using Spool.Client;

var address = new Uri("https://spool.example.org");
var apiKey = Environment.GetEnvironmentVariable("SPOOL_CLIENT_API_KEY")
    ?? throw new InvalidOperationException("Set SPOOL_CLIENT_API_KEY.");
var client = new SpoolClient(address, "demo", new ApiKeyCredentialProvider(apiKey));
var publisher = new MessagePublisher(client);

var receipt = await publisher.PublishJsonAsync(
    PublishTarget.Queue("jobs"), "jobs.requested", new { jobId = "job-54" },
    new PublishOptions { DeduplicationKey = "job-54", TimeToLive = TimeSpan.FromMinutes(5) });
```

Erfolgreiches erstes Publish liefert `Created`. Wird dieselbe Operation mit demselben Deduplizierungsschlüssel und identischem Inhalt erneut gesendet, liefert das Receipt `Existing` mit der ursprünglichen Message-ID. Binäre Nachrichten können mit `PublishAsync` und explizitem Content-Type gesendet werden.

## Receive und Complete

```csharp
var batch = await client.ReceiveAsync(
    DeliveryTarget.Queue("jobs"), new ReceiveOptions { Wait = TimeSpan.FromSeconds(30) });
foreach (var delivery in batch)
{
    // Apply idempotent business effects before settling the delivery.
    await client.CompleteAsync(delivery.Lease);
}
```

`Receive` kann eine leere Liste zurückgeben. SPOOL kann eine Zustellung nach einem Fehler oder Lease-Ablauf wiederholen. Verwende für fachliche Seiteneffekte eine transaktionale Inbox oder einen stabilen fachlichen Idempotenzschlüssel. Ein Consumer kann mit `RenewAsync` einen gültigen Lease verlängern oder mit `AbandonAsync` eine erneute Zustellung ermöglichen. Für Topic-Abonnements verwende `DeliveryTarget.Subscription(topic, subscription)`.

Mit `services.AddSpool(options => …).UseApiKey(apiKey).AddConsumer<TMessage, THandler>(target)` läuft der Consumer als Hosted Service. Implementiere `IMessageHandler<TMessage>` für die Verarbeitung. Eine erfolgreich abgeschlossene Handler-Aufgabe führt zur Bestätigung. Der Hosted Service erneuert aktive Leases und lässt beim Beenden laufende Arbeit innerhalb des Drain-Budgets abschließen.

## Fehler und Wiederholung

| Fehler | Bedeutung und Behandlung |
| --- | --- |
| `SpoolAuthenticationException` (401) | Prüfe Credential, Ablauf und Schlüsselwiderruf. |
| `SpoolForbiddenException` (403) | Prüfe Namespace, Anwendungsidentität und Rechte am Ziel. |
| `SpoolDeduplicationConflictException` (409) | Ein identischer Deduplizierungsschlüssel wurde für unterschiedliche Inhalte verwendet. Prüfe den ursprünglichen Publish. |
| `SpoolLeaseLostException` (409) oder `SpoolLeaseExpiredException` | Die Zustellung kann erneut vergeben werden. Die Verarbeitung muss Wiederholungen vertragen. |
| `SpoolRateLimitedException` (429) | Berücksichtige `RetryAfter`, wenn der Broker ein Warteintervall zurückgegeben hat. |
| `SpoolTransportException`, `SpoolProtocolException`, `SpoolOperationCanceledException` | Prüfe `Outcome`. Ein `Unknown` kann nach erfolgreichem Commit auftreten, wenn die Antwort verloren ging. Wiederhole ein dedupliziertes Publish nur mit demselben Schlüssel und unveränderten Daten. |

Das SDK budgetiert bei Receive die angeforderte Wartezeit plus 15 Sekunden für den Austausch. Richte Proxy-Zeitlimits für einen 30-Sekunden-Long-Poll mit genügend Reserve ein, beispielsweise 60 Sekunden.

[Repository und Broker-Dokumentation](https://github.com/stecklum/spool)
