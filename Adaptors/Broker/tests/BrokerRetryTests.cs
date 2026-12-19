// This file is part of the ArmoniK project
// 
// Copyright (C) ANEO, 2021-2026. All rights reserved.
// 
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published
// by the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
// 
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY, without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
// 
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

using System.Diagnostics;
using System.Net;
using System.Text;

using ArmoniK.Core.Base;
using ArmoniK.Core.Base.DataStructures;

using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

using NUnit.Framework;

namespace ArmoniK.Core.Adapters.Broker.Tests;

/// <summary>
///   Retries of the adapter against a scripted server, for the answers the real server cannot be made to give on demand.
/// </summary>
[TestFixture]
[NonParallelizable]
public class BrokerRetryTests
{
  [SetUp]
  public void SetUp()
  {
    port_     = BrokerIntegrationTests.FreePort();
    listener_ = new HttpListener();
    listener_.Prefixes.Add($"http://127.0.0.1:{port_}/");
    listener_.Start();
  }

  [TearDown]
  public async Task TearDown()
  {
    listener_?.Close();
    foreach (var provider in providers_)
    {
      await provider.DisposeAsync();
    }

    providers_.Clear();
  }

  private readonly List<ServiceProvider> providers_ = [];
  private          HttpListener?         listener_;
  private          int                   port_;

  /// <summary>
  ///   Answers the enqueue requests with the given statuses in turn, and records when each one arrived.
  /// </summary>
  private async Task<List<TimeSpan>> Serve(IReadOnlyList<(HttpStatusCode Status, string? RetryAfter)> answers)
  {
    var watch    = Stopwatch.StartNew();
    var arrivals = new List<TimeSpan>();
    foreach (var (status, retryAfter) in answers)
    {
      var context = await listener_!.GetContextAsync();
      arrivals.Add(watch.Elapsed);
      var response = context.Response;
      response.StatusCode = (int)status;
      if (retryAfter is not null)
      {
        response.Headers["Retry-After"] = retryAfter;
      }

      if (status != HttpStatusCode.NoContent)
      {
        var body = Encoding.UTF8.GetBytes($$"""{"type":"urn:armonik:broker:overloaded","status":{{(int)status}},"retryable":true}""");
        response.ContentType = "application/problem+json";
        await response.OutputStream.WriteAsync(body);
      }

      response.Close();
    }

    return arrivals;
  }

  /// <summary>
  ///   Answers every request with <paramref name="status" />, until the listener closes.
  /// </summary>
  private async Task ServeForever(HttpStatusCode status)
  {
    try
    {
      while (true)
      {
        var context = await listener_!.GetContextAsync();
        context.Response.StatusCode = (int)status;
        context.Response.Close();
      }
    }
    catch (Exception) when (!listener_!.IsListening)
    {
    }
  }

  /// <summary>
  ///   Accepts requests and never answers them, until the listener closes.
  /// </summary>
  private async Task Hang()
  {
    try
    {
      while (true)
      {
        await listener_!.GetContextAsync();
      }
    }
    catch (Exception) when (!listener_!.IsListening)
    {
    }
  }

  private ServiceProvider Build(IDictionary<string, string?>? overrides = null)
  {
    var settings = new Dictionary<string, string?>
                   {
                     ["Broker:Endpoint"]         = $"http://127.0.0.1:{port_}",
                     ["Broker:Http2"]            = "false",
                     ["Broker:MaxRetryDuration"] = "00:00:20",
                   };
    foreach (var (key, value) in overrides ?? new Dictionary<string, string?>())
    {
      settings[key] = value;
    }

    var configuration = new ConfigurationManager();
    configuration.AddInMemoryCollection(settings);
    var services = new ServiceCollection();
    services.AddLogging();
    new QueueBuilder().Build(services,
                             configuration,
                             NullLogger.Instance);
    var provider = services.BuildServiceProvider();
    providers_.Add(provider);
    return provider;
  }

  private IPushQueueStorage BuildPush(IDictionary<string, string?>? overrides = null)
    => Build(overrides)
      .GetRequiredService<IPushQueueStorage>();

  private IPullQueueStorage BuildPull(IDictionary<string, string?>? overrides = null)
    => Build(overrides)
      .GetRequiredService<IPullQueueStorage>();

  private static Task Push(IPushQueueStorage push)
    => push.PushMessagesAsync([
                                new MessageData("t1",
                                                "s1",
                                                new TaskOptions
                                                {
                                                  Priority    = 1,
                                                  PartitionId = "part",
                                                }),
                              ],
                              "part");

  private static async Task<int> Pull(IPullQueueStorage pull)
  {
    var count = 0;
    await foreach (var _ in pull.PullMessagesAsync("part",
                                                   1)
                                .WithCancellation(CancellationToken.None))
    {
      count++;
    }

    return count;
  }

  [Test]
  public async Task PullAbsorbsATransientFailure()
  {
    var pull   = BuildPull();
    var server = Serve([(HttpStatusCode.ServiceUnavailable, null)]);
    Assert.That(await Pull(pull)
                  .WaitAsync(TimeSpan.FromSeconds(10)),
                Is.Zero);
    await server;
  }

  [TestCase(HttpStatusCode.BadRequest)]
  [TestCase(HttpStatusCode.NotFound)]
  [TestCase(HttpStatusCode.Unauthorized)]
  public async Task PullThrowsAFinalFailure(HttpStatusCode status)
  {
    var pull   = BuildPull();
    var server = Serve([(status, null)]);
    var e = Assert.ThrowsAsync<HttpRequestException>(() => Pull(pull)
                                                       .WaitAsync(TimeSpan.FromSeconds(10)));
    Assert.That(e!.StatusCode,
                Is.EqualTo(status));
    await server;
  }

  [Test]
  public async Task RetryAfterIsRespected()
  {
    var push   = BuildPush();
    var server = Serve([(HttpStatusCode.ServiceUnavailable, "1"), (HttpStatusCode.NoContent, null)]);
    await Push(push)
      .WaitAsync(TimeSpan.FromSeconds(10));
    var arrivals = await server;
    Assert.That(arrivals[1] - arrivals[0],
                Is.GreaterThanOrEqualTo(TimeSpan.FromMilliseconds(900)),
                "the server asked to wait one second before retrying");
  }

  [Test]
  public async Task EnqueueRetriesATooManyRequests()
  {
    var push   = BuildPush();
    var server = Serve([(HttpStatusCode.TooManyRequests, "0"), (HttpStatusCode.NoContent, null)]);
    await Push(push)
      .WaitAsync(TimeSpan.FromSeconds(10));
    Assert.That(await server,
                Has.Count.EqualTo(2));
  }

  [Test]
  public void EnqueueStopsRetryingAtMaxRetryDuration()
  {
    var push = BuildPush(new Dictionary<string, string?>
                         {
                           ["Broker:MaxRetryDuration"] = "00:00:02",
                         });
    _ = ServeForever(HttpStatusCode.ServiceUnavailable);
    var watch = Stopwatch.StartNew();
    Assert.CatchAsync(() => Push(push)
                        .WaitAsync(TimeSpan.FromSeconds(15)));
    Assert.That(watch.Elapsed,
                Is.GreaterThanOrEqualTo(TimeSpan.FromSeconds(1.9))
                  .And.LessThan(TimeSpan.FromSeconds(10)));
  }

  [Test]
  public async Task PullTreatsATimeoutAsTransient()
  {
    var pull = BuildPull(new Dictionary<string, string?>
                         {
                           ["Broker:PullWait"]       = "00:00:01",
                           ["Broker:RequestTimeout"] = "00:00:01",
                         });
    _ = Hang();
    Assert.That(await Pull(pull)
                  .WaitAsync(TimeSpan.FromSeconds(15)),
                Is.Zero);
  }

  [Test]
  public async Task PullGivesUpOnAnUnresolvableHostAfterMaxRetryDuration()
  {
    // .invalid never resolves (RFC 6761); in Kubernetes, a service name may not resolve yet.
    var pull = BuildPull(new Dictionary<string, string?>
                         {
                           ["Broker:Endpoint"]         = "http://broker.invalid:8080",
                           ["Broker:MaxRetryDuration"] = "00:00:02",
                         });
    var watch = Stopwatch.StartNew();
    Assert.That(await Pull(pull)
                  .WaitAsync(TimeSpan.FromSeconds(15)),
                Is.Zero,
                "retried as a network failure first");
    var e = Assert.CatchAsync<HttpRequestException>(async () =>
                                                    {
                                                      while (watch.Elapsed < TimeSpan.FromSeconds(10))
                                                      {
                                                        await Pull(pull)
                                                          .WaitAsync(TimeSpan.FromSeconds(15));
                                                      }
                                                    });
    Assert.That(e!.HttpRequestError,
                Is.EqualTo(HttpRequestError.NameResolutionError));
    Assert.That(watch.Elapsed,
                Is.GreaterThanOrEqualTo(TimeSpan.FromSeconds(1.9))
                  .And.LessThan(TimeSpan.FromSeconds(10)));
  }

  [Test]
  public async Task PullKeepsAbsorbingABrokerThatAnswers503()
  {
    var pull = BuildPull(new Dictionary<string, string?>
                         {
                           ["Broker:MaxRetryDuration"] = "00:00:01",
                         });
    _ = ServeForever(HttpStatusCode.ServiceUnavailable);
    var watch = Stopwatch.StartNew();
    while (watch.Elapsed < TimeSpan.FromSeconds(3))
    {
      Assert.That(await Pull(pull)
                    .WaitAsync(TimeSpan.FromSeconds(15)),
                  Is.Zero,
                  "a broker that answers is reachable, however long it stays busy");
    }
  }

  [Test]
  public void SettlementIsBoundedByItsBound()
  {
    var client = Build()
      .GetRequiredService<BrokerClient>();
    _ = Hang();
    var watch = Stopwatch.StartNew();
    Assert.CatchAsync<OperationCanceledException>(() => client.AckAsync("token",
                                                                        null,
                                                                        TimeSpan.FromSeconds(1))
                                                              .WaitAsync(TimeSpan.FromSeconds(15)));
    Assert.That(watch.Elapsed,
                Is.LessThan(TimeSpan.FromSeconds(5)),
                "an ack does not outlive the lease of its message");
  }
}
