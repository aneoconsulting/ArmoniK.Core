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

using System.Net;

using ArmoniK.Core.Base;
using ArmoniK.Core.Utils;

using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

using NUnit.Framework;

namespace ArmoniK.Core.Adapters.Broker.Tests;

/// <summary>
///   Validation of the adapter options at startup.
/// </summary>
[TestFixture]
public class BrokerOptionsTests
{
  private static void Build(Dictionary<string, string?> settings)
  {
    var configuration = new ConfigurationManager();
    configuration.AddInMemoryCollection(settings);
    new QueueBuilder().Build(new ServiceCollection(),
                             configuration,
                             NullLogger.Instance);
  }

  [TestCase("true",
            "0",
            false)]
  [TestCase("true",
            "-1",
            false)]
  [TestCase("true",
            "1024",
            true)]
  [TestCase("false",
            "0",
            true)]
  public void CacheCapacityIsRequiredWithAffinity(string affinity,
                                                  string capacity,
                                                  bool   valid)
  {
    var settings = new Dictionary<string, string?>
                   {
                     ["Broker:Endpoint"]           = "http://127.0.0.1:1",
                     ["Broker:Affinity"]           = affinity,
                     ["Broker:CacheCapacityBytes"] = capacity,
                   };
    if (valid)
    {
      Assert.DoesNotThrow(() => Build(settings));
    }
    else
    {
      Assert.Throws<InvalidOperationException>(() => Build(settings));
    }
  }

  [TestCase("PullWait",
            "00:00:00")]
  [TestCase("RequestTimeout",
            "00:00:00")]
  [TestCase("RequestTimeout",
            "2.00:00:00")]
  [TestCase("MaxRetryDuration",
            "00:00:00.001")]
  [TestCase("MaxBatchItems",
            "0")]
  [TestCase("CaFile",
            "/nonexistent/ca.pem")]
  [TestCase("ClientCertificateFile",
            "/nonexistent/cert.pem")]
  public void InvalidOptionsFailAtStartup(string option,
                                          string value)
    => Assert.That(() => Build(new Dictionary<string, string?>
                               {
                                 ["Broker:Endpoint"]  = "http://127.0.0.1:1",
                                 [$"Broker:{option}"] = value,
                               }),
                   Throws.Exception);

  [Test]
  public void NodeIdIsFoundFromTheHostName()
    => Assert.That(NodeIdentity.Resolve(new Broker
                                        {
                                          NodeIdSource = Broker.IdSource.HostName,
                                        }),
                   Is.EqualTo(Dns.GetHostName()));

  [Test]
  public void LoopbackIsNoNodeId()
  {
    var options = new Broker
                  {
                    NodeIdSource = Broker.IdSource.Ip,
                  };
    var ip = LocalIpFinder.LocalIpv4Address();
    if (ip == "127.0.0.1")
    {
      // The fallback of LocalIpFinder would give every agent the same node.
      Assert.Throws<InvalidOperationException>(() => NodeIdentity.Resolve(options));
    }
    else
    {
      Assert.That(NodeIdentity.Resolve(options),
                  Is.EqualTo(ip));
    }
  }

  [Test]
  public void ExplicitNodeIdWinsOverItsSource()
    => Assert.That(NodeIdentity.Resolve(new Broker
                                        {
                                          NodeId       = "cache-group-1",
                                          NodeIdSource = Broker.IdSource.NodeName,
                                        }),
                   Is.EqualTo("cache-group-1"));

  [Test]
  [NonParallelizable]
  public async Task NodeNameIsReadFromTheEnvironment()
  {
    var previous = Environment.GetEnvironmentVariable("NODE_NAME");
    try
    {
      Environment.SetEnvironmentVariable("NODE_NAME",
                                         "k8s-node-3");
      Assert.That(NodeIdentity.Resolve(new Broker
                                       {
                                         NodeIdSource = Broker.IdSource.NodeName,
                                       }),
                  Is.EqualTo("k8s-node-3"));

      // Missing: the pull side fails at startup rather than falling back to another identity, the submit side
      // does not need it.
      Environment.SetEnvironmentVariable("NODE_NAME",
                                         null);
      var configuration = new ConfigurationManager();
      configuration.AddInMemoryCollection(new Dictionary<string, string?>
                                          {
                                            ["Broker:Endpoint"]     = "http://127.0.0.1:1",
                                            ["Broker:Affinity"]     = "true",
                                            ["Broker:NodeIdSource"] = "NodeName",
                                          });
      var services = new ServiceCollection();
      services.AddLogging();
      new QueueBuilder().Build(services,
                               configuration,
                               NullLogger.Instance);
      await using var provider = services.BuildServiceProvider();
      Assert.DoesNotThrowAsync(() => provider.GetRequiredService<IPushQueueStorage>()
                                             .Init(CancellationToken.None));
      Assert.ThrowsAsync<InvalidOperationException>(() => provider.GetRequiredService<IPullQueueStorage>()
                                                                  .Init(CancellationToken.None));
    }
    finally
    {
      Environment.SetEnvironmentVariable("NODE_NAME",
                                         previous);
    }
  }
}
