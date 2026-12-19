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

using System;
using System.Net.Http;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Threading;

using ArmoniK.Core.Base;
using ArmoniK.Core.Utils;

using JetBrains.Annotations;

using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace ArmoniK.Core.Adapters.Broker;

/// <summary>
///   Registers the ArmoniK Broker queue in the dependency injection container.
/// </summary>
[PublicAPI]
public class QueueBuilder : IDependencyInjectionBuildable
{
  /// <summary>
  ///   Period of the HTTP/2 PING frames keeping idle connections alive through firewalls and NAT.
  /// </summary>
  private static readonly TimeSpan KeepAlivePingPeriod = TimeSpan.FromSeconds(30);

  /// <summary>
  ///   Timeout of a TCP connection establishment.
  /// </summary>
  private static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(10);

  /// <summary>
  ///   Bounds Polly puts on a timeout strategy; checked here so that a wrong value fails at startup.
  /// </summary>
  private static readonly TimeSpan MinTimeout = TimeSpan.FromMilliseconds(10);

  private static readonly TimeSpan MaxTimeout = TimeSpan.FromDays(1);

  /// <inheritdoc />
  public void Build(IServiceCollection   serviceCollection,
                    ConfigurationManager configuration,
                    ILogger              logger)
  {
    var options = configuration.GetRequiredValue<Broker>(Broker.SettingSection);
    if (string.IsNullOrEmpty(options.Endpoint))
    {
      throw new InvalidOperationException($"{Broker.SettingSection}:{nameof(Broker.Endpoint)} is required");
    }

    if (options.Affinity && options.CacheCapacityBytes <= 0)
    {
      throw new
        InvalidOperationException($"{Broker.SettingSection}:{nameof(Broker.CacheCapacityBytes)} must be positive with {Broker.SettingSection}:{nameof(Broker.Affinity)}");
    }

    if (options.PullWait <= TimeSpan.Zero)
    {
      throw new InvalidOperationException($"{Broker.SettingSection}:{nameof(Broker.PullWait)} must be positive");
    }

    foreach (var (name, value) in new[]
                                  {
                                    (nameof(Broker.RequestTimeout), options.RequestTimeout),
                                    (nameof(Broker.MaxRetryDuration), options.MaxRetryDuration),
                                  })
    {
      if (value < MinTimeout || value > MaxTimeout)
      {
        throw new InvalidOperationException($"{Broker.SettingSection}:{name} must be between {MinTimeout} and {MaxTimeout}");
      }
    }

    if (options.MaxBatchItems < 1)
    {
      throw new InvalidOperationException($"{Broker.SettingSection}:{nameof(Broker.MaxBatchItems)} must be at least 1");
    }

    // Read at startup, so that a missing or invalid file fails here rather than at the first request.
    var clientCertificates = string.IsNullOrEmpty(options.ClientCertificateFile)
                               ? null
                               : new X509CertificateCollection
                                 {
                                   X509Certificate2.CreateFromPemFile(options.ClientCertificateFile,
                                                                      string.IsNullOrEmpty(options.ClientKeyFile)
                                                                        ? null
                                                                        : options.ClientKeyFile),
                                 };
    var validation = string.IsNullOrEmpty(options.CaFile)
                       ? null
                       : CertificateValidator.CreateCallback(options.CaFile,
                                                             options.AllowHostMismatch,
                                                             logger);

    serviceCollection.AddSingleton(options);
    // Request logging is removed: the Pollster long polls in a loop, which would log several lines per second at Information.
    serviceCollection.AddHttpClient(BrokerClient.HttpClientName,
                                    client =>
                                    {
                                      client.BaseAddress = new Uri(options.Endpoint.TrimEnd('/') + "/");
                                      client.Timeout     = Timeout.InfiniteTimeSpan;
                                    })
                     .ConfigurePrimaryHttpMessageHandler(() => CreateHandler(clientCertificates,
                                                                             validation))
                     .AddHttpMessageHandler<RetryHandler>()
                     .RemoveAllLoggers();
    serviceCollection.AddTransient<RetryHandler>();
    serviceCollection.AddSingleton<BrokerClient>();
    serviceCollection.AddSingleton<IPullQueueStorage, PullQueueStorage>();
    serviceCollection.AddSingleton<IPushQueueStorage, PushQueueStorage>();
  }

  private static SocketsHttpHandler CreateHandler(X509CertificateCollection?           clientCertificates,
                                                  RemoteCertificateValidationCallback? validation)
  {
    var handler = new SocketsHttpHandler
                  {
                    EnableMultipleHttp2Connections = true,
                    KeepAlivePingDelay             = KeepAlivePingPeriod,
                    KeepAlivePingTimeout           = KeepAlivePingPeriod,
                    KeepAlivePingPolicy            = HttpKeepAlivePingPolicy.Always,
                    ConnectTimeout                 = ConnectTimeout,
                    // The broker is a service of the deployment: an HTTP proxy of the environment must not
                    // take its requests, nor resolve its name in its place.
                    UseProxy = false,
                  };

    if (clientCertificates is not null)
    {
      handler.SslOptions.ClientCertificates = clientCertificates;
    }

    if (validation is not null)
    {
      handler.SslOptions.RemoteCertificateValidationCallback = validation;
    }

    return handler;
  }
}
