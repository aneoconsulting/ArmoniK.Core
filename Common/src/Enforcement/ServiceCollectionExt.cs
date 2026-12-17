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
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Authorization;
using ArmoniK.Core.Common.Injection.Options;
using ArmoniK.Core.Common.Storage;
using ArmoniK.Core.Utils;

using Grpc.AspNetCore.Server;

using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;

namespace ArmoniK.Core.Common.Enforcement;

/// <summary>
///   Registration of the authorization of requests
/// </summary>
public static class ServiceCollectionExt
{
  /// <summary>
  ///   Every method a caller can authenticate with
  /// </summary>
  private const CallerAuthentication AllMethods = CallerAuthentication.Cert | CallerAuthentication.Token | CallerAuthentication.Headers;

  private static readonly string AuthenticationKey = $"{AuthorizationOptions.SettingSection}:{nameof(AuthorizationOptions.Authentication)}";

  /// <summary>
  ///   Settings of <see cref="IdentityOptions" /> read only with <see cref="CallerAuthentication.Token" />
  /// </summary>
  private static readonly string[] TokenSettings =
  [
    nameof(IdentityOptions.Authority), nameof(IdentityOptions.Audience), nameof(IdentityOptions.TenantId), nameof(IdentityOptions.SubjectClaim),
    nameof(IdentityOptions.RolesClaim), nameof(IdentityOptions.RequireHttpsMetadata), nameof(IdentityOptions.MetadataRefreshInterval),
    nameof(IdentityOptions.ValidateTokens),
  ];

  /// <summary>
  ///   Settings of <see cref="IdentityOptions" /> read only with <see cref="CallerAuthentication.Cert" />
  /// </summary>
  private static readonly string[] CertificateSettings = [nameof(IdentityOptions.CertificateHeader)];

  /// <summary>
  ///   Settings of <see cref="IdentityOptions" /> read only with <see cref="CallerAuthentication.Headers" />
  /// </summary>
  private static readonly string[] HeaderSettings = [nameof(IdentityOptions.UserHeader), nameof(IdentityOptions.RolesHeader)];

  /// <summary>
  ///   Flags of the removed authentication which, when true, made it check callers
  /// </summary>
  private static readonly string[] LegacyRequirements = ["Authenticator:RequireAuthentication", "Authenticator:RequireAuthorization"];

  /// <summary>
  ///   Register the authorization of requests when a method of authentication is selected
  /// </summary>
  /// <param name="services">Collection of services</param>
  /// <param name="configuration">Configuration of the application</param>
  /// <param name="logger">Logger warning about the settings of methods that are not selected</param>
  /// <returns>
  ///   Whether authorization is enabled, in which case the host must call
  ///   <see cref="CallerAuthenticationMiddlewareExt.UseCallerAuthentication" /> after routing and
  ///   <see cref="InitArmoniKAuthorizationAsync" /> before serving requests
  /// </returns>
  /// <remarks>
  ///   Called after <see cref="Injection.ArmoniKPlanesExt.AddArmoniKControlPlane" />, so that
  ///   <see cref="AuthorizationInterceptor" /> runs after the exception interceptor and refusals are reported like other
  ///   errors.
  /// </remarks>
  /// <exception cref="InvalidOperationException">The configuration is invalid</exception>
  public static bool AddArmoniKAuthorization(this IServiceCollection services,
                                             IConfiguration          configuration,
                                             ILogger                 logger)
  {
    ThrowIfLegacyConfiguration(configuration,
                               logger);

    var options = configuration.GetInitializedValue<AuthorizationOptions>(AuthorizationOptions.SettingSection);

    // The binder takes any number, such as 4 or -1, as a value of the enumeration
    if ((options.Authentication & ~AllMethods) != 0)
    {
      throw new InvalidOperationException($"{AuthenticationKey} '{configuration[AuthenticationKey]}' holds an unknown method: "            +
                                          $"use {CallerAuthentication.None}, or one or more of {CallerAuthentication.Cert}, "              +
                                          $"{CallerAuthentication.Token} and {CallerAuthentication.Headers} separated by commas, such as " +
                                          $"{CallerAuthentication.Cert},{CallerAuthentication.Token}");
    }

    // Only warned about, so that authorization can be disabled without removing the settings of the methods
    WarnUnusedSettings(configuration,
                       options.Authentication,
                       logger);

    if (options.Authentication == CallerAuthentication.None)
    {
      return false;
    }

    // Past the maximum, twice the delay a revocation waits for is no longer a delay; at zero or below, nothing is cached
    if (options.GrantCacheTtl <= TimeSpan.Zero || options.GrantCacheTtl > AuthorizationOptions.MaxGrantCacheTtl)
    {
      throw new InvalidOperationException($"{AuthorizationOptions.SettingSection}:{nameof(AuthorizationOptions.GrantCacheTtl)} " +
                                          $"'{options.GrantCacheTtl}' must be greater than zero and at most {AuthorizationOptions.MaxGrantCacheTtl}");
    }

    if (options.GrantReadTimeout <= TimeSpan.Zero || options.GrantReadTimeout > AuthorizationOptions.MaxGrantCacheTtl)
    {
      throw new InvalidOperationException($"{AuthorizationOptions.SettingSection}:{nameof(AuthorizationOptions.GrantReadTimeout)} " +
                                          $"'{options.GrantReadTimeout}' must be greater than zero and at most {AuthorizationOptions.MaxGrantCacheTtl}");
    }

    var identity = configuration.GetInitializedValue<IdentityOptions>(IdentityOptions.SettingSection);

    if (options.Authentication.HasFlag(CallerAuthentication.Cert) && string.IsNullOrWhiteSpace(identity.CertificateHeader))
    {
      throw new InvalidOperationException($"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.CertificateHeader)} cannot be empty " +
                                          $"when {AuthenticationKey} holds {CallerAuthentication.Cert}");
    }

    if (options.Authentication.HasFlag(CallerAuthentication.Token) && identity.ValidateTokens && string.IsNullOrWhiteSpace(identity.Authority))
    {
      throw new InvalidOperationException($"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.Authority)} is required when "                   +
                                          $"{AuthenticationKey} holds {CallerAuthentication.Token}, unless {nameof(IdentityOptions.ValidateTokens)} " +
                                          "is false and the tokens are written by a trusted proxy");
    }

    if (options.Authentication.HasFlag(CallerAuthentication.Headers) &&
        (string.IsNullOrWhiteSpace(identity.UserHeader) || string.IsNullOrWhiteSpace(identity.RolesHeader)))
    {
      throw new InvalidOperationException($"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.UserHeader)} and "                   +
                                          $"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.RolesHeader)} cannot be empty when " +
                                          $"{AuthenticationKey} holds {CallerAuthentication.Headers}");
    }

    ThrowIfHeadersOverlap(options.Authentication,
                          identity);

    // Refuse to start on a configuration whose grants would be refused
    var sets = AuthorizationConfiguration.PermissionSets(options.PermissionSets);
    DecisionEngine.Build(AuthorizationConfiguration.Grants(options.Grants),
                         sets,
                         out var rejected);
    if (rejected.Count != 0)
    {
      throw new InvalidOperationException($"The configuration holds grants that are refused: {string.Join("; ", rejected.Select(r => r.Error.Message))}");
    }

    services.TryAddSingleton(TimeProvider.System);
    services.AddSingleton(options)
            .AddSingleton(identity)
            .AddSingleton<IDecisionEngineProvider, StoredDecisionEngineProvider>()
            .AddSingleton<AuthorizationReconciler>()
            .AddSingleton<AuthorizationAudit>()
            .AddSingleton<AuthorizationEnforcer>()
            .AddSingleton<AuthorizationInterceptor>();
    services.AddSingletonWithHealthCheck<CallerResolver>(nameof(CallerResolver));
    services.Configure<GrpcServiceOptions>(grpc => grpc.Interceptors.Add<AuthorizationInterceptor>());

    if (!options.Authentication.HasFlag(CallerAuthentication.Token))
    {
      return true;
    }

    if (identity.ValidateTokens)
    {
      AddTokenValidation(services,
                         identity);
    }
    else
    {
      AddUnvalidatedTokens(services,
                           identity);
    }

    return true;
  }

  /// <summary>
  ///   Initialize the storage of the grants, then write the grants of the configuration into it
  /// </summary>
  /// <param name="services">Services of the host</param>
  /// <param name="reconcile">Whether the grants of the configuration are written into the storage</param>
  /// <param name="cancellationToken">Token used to cancel the initialization</param>
  /// <returns>
  ///   Task representing the asynchronous execution of the method
  /// </returns>
  public static async Task InitArmoniKAuthorizationAsync(this IServiceProvider services,
                                                         bool                  reconcile,
                                                         CancellationToken     cancellationToken = default)
  {
    await services.GetRequiredService<IAuthorizationTable>()
                  .Init(cancellationToken)
                  .ConfigureAwait(false);

    if (reconcile)
    {
      await services.GetRequiredService<AuthorizationReconciler>()
                    .ReconcileAsync(cancellationToken)
                    .ConfigureAwait(false);
    }
  }

  /// <summary>
  ///   Refuse headers read by the selected methods that name the same header, which would be read as two credentials, or
  ///   as both the user and the roles. Header names are case-insensitive
  /// </summary>
  private static void ThrowIfHeadersOverlap(CallerAuthentication authentication,
                                            IdentityOptions      identity)
  {
    var headers = new List<(string Setting, string Header)>();
    if (authentication.HasFlag(CallerAuthentication.Cert))
    {
      headers.Add(($"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.CertificateHeader)}", identity.CertificateHeader));
    }

    if (authentication.HasFlag(CallerAuthentication.Token))
    {
      headers.Add((CallerAuthentication.Token.ToString(), "Authorization"));
    }

    if (authentication.HasFlag(CallerAuthentication.Headers))
    {
      headers.Add(($"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.UserHeader)}", identity.UserHeader));
      headers.Add(($"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.RolesHeader)}", identity.RolesHeader));
    }

    var overlap = headers.GroupBy(header => header.Header.Trim(),
                                  StringComparer.OrdinalIgnoreCase)
                         .FirstOrDefault(group => group.Count() > 1);
    if (overlap is not null)
    {
      throw new InvalidOperationException($"{string.Join(" and ", overlap.Select(header => header.Setting))} name the same header '{overlap.Key}'");
    }
  }

  /// <summary>
  ///   Warn about the identity settings written for a method that is not selected, which are ignored
  /// </summary>
  private static void WarnUnusedSettings(IConfiguration       configuration,
                                         CallerAuthentication authentication,
                                         ILogger              logger)
  {
    foreach (var (method, settings) in new[]
                                       {
                                         (CallerAuthentication.Token, TokenSettings),
                                         (CallerAuthentication.Cert, CertificateSettings),
                                         (CallerAuthentication.Headers, HeaderSettings),
                                       })
    {
      if (authentication.HasFlag(method))
      {
        continue;
      }

      foreach (var setting in settings.Select(setting => $"{IdentityOptions.SettingSection}:{setting}")
                                      .Where(key => configuration[key] is not null))
      {
        logger.LogWarning("{Setting} is ignored: {Method} is not selected in {AuthenticationSetting} ({Authentication})",
                          setting,
                          method,
                          AuthenticationKey,
                          authentication);
      }
    }
  }

  /// <summary>
  ///   Refuse to start on a configuration requiring the removed authentication without an explicit choice about
  ///   authorization, since ignoring it would leave every request allowed, and on the removed
  ///   <c>Authorization:Enabled</c>. The other settings of the removed authentication are only warned about, since they
  ///   allowed every request already.
  /// </summary>
  /// <param name="configuration">Configuration of the application</param>
  /// <param name="logger">Logger warning about the settings of the removed authentication that are ignored</param>
  /// <exception cref="InvalidOperationException">The configuration requires the removed authentication</exception>
  public static void ThrowIfLegacyConfiguration(IConfiguration configuration,
                                                ILogger        logger)
  {
    // Ignoring it would allow every request of a deployment that enabled authorization
    if (configuration[$"{AuthorizationOptions.SettingSection}:Enabled"] is not null)
    {
      throw new InvalidOperationException($"{AuthorizationOptions.SettingSection}:Enabled is replaced by {AuthenticationKey}, the methods callers " +
                                          $"authenticate with: {CallerAuthentication.Cert} for client certificates forwarded by the ingress, "      +
                                          $"{CallerAuthentication.Token} for tokens, {CallerAuthentication.Cert},{CallerAuthentication.Token} for " +
                                          $"both, or {CallerAuthentication.None} to allow every request. Remove {AuthorizationOptions.SettingSection}:Enabled");
    }

    var legacy = new[]
      {
        "Authenticator",
        "InitServices:Authentication",
        "Components:AuthenticationStorage",
      }.Where(key => configuration.GetSection(key)
                                  .Exists())
       .ToList();

    if (legacy.Count == 0 || configuration[AuthenticationKey] is not null)
    {
      return;
    }

    var required = LegacyRequirements.Where(key => IsTrueLegacyFlag(configuration[key]))
                                     .ToList();

    if (required.Count != 0)
    {
      throw new InvalidOperationException($"The configuration requires the removed authentication ({string.Join(", ", required)}). Set "        +
                                          $"{AuthenticationKey} explicitly, to {CallerAuthentication.Cert}, {CallerAuthentication.Token} or "   +
                                          $"{CallerAuthentication.Cert},{CallerAuthentication.Token} to authorize requests with grants, or to " +
                                          $"{CallerAuthentication.None} to allow every request, and remove these settings");
    }

    logger.LogWarning("{Settings} of the removed authentication are ignored: every request is allowed, as before, until {AuthenticationSetting} is set",
                      string.Join(", ",
                                  legacy),
                      AuthenticationKey);
  }

  /// <summary>
  ///   Whether a flag of the removed authentication is true: absent means false, as the removed appsettings.json wrote,
  ///   and a value that is not false is taken as true, so that a misspelled value never leaves every request allowed
  /// </summary>
  private static bool IsTrueLegacyFlag(string? value)
    => value is not null && !(bool.TryParse(value,
                                            out var flag) && !flag);

  private static void AddTokenValidation(IServiceCollection services,
                                         IdentityOptions    identity)
  {
    if (string.IsNullOrWhiteSpace(identity.Audience))
    {
      throw new InvalidOperationException($"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.Audience)} is required with an authority: " +
                                          "without it, a token issued for another application of the same provider is accepted");
    }

    if (!Uri.TryCreate(identity.Authority,
                       UriKind.Absolute,
                       out var authority) || (identity.RequireHttpsMetadata && authority.Scheme != Uri.UriSchemeHttps))
    {
      throw new InvalidOperationException($"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.Authority)} '{identity.Authority}' must be an " +
                                          $"absolute URI, using HTTPS while {nameof(IdentityOptions.RequireHttpsMetadata)} is set");
    }

    // JwtBearer only checks the interval when it first reads the metadata, which would refuse every token instead of starting
    if (identity.MetadataRefreshInterval < BaseConfigurationManager.MinimumRefreshInterval)
    {
      throw new InvalidOperationException($"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.MetadataRefreshInterval)} " +
                                          $"'{identity.MetadataRefreshInterval}' must be at least {BaseConfigurationManager.MinimumRefreshInterval}");
    }

    ThrowIfNoClaims(identity);

    services.AddAuthentication()
            .AddJwtBearer(jwt =>
                          {
                            jwt.Authority            = identity.Authority;
                            jwt.Audience             = identity.Audience;
                            jwt.RequireHttpsMetadata = identity.RequireHttpsMetadata;
                            jwt.RefreshInterval      = identity.MetadataRefreshInterval;
                            jwt.MapInboundClaims     = false;
                            jwt.TokenValidationParameters = new TokenValidationParameters
                                                            {
                                                              ValidateIssuer           = true,
                                                              ValidateAudience         = true,
                                                              ValidAudience            = identity.Audience,
                                                              ValidateIssuerSigningKey = true,
                                                              ValidateLifetime         = true,
                                                            };

                            if (!string.IsNullOrWhiteSpace(identity.TenantId))
                            {
                              jwt.Events = new JwtBearerEvents
                                           {
                                             OnTokenValidated = context =>
                                                                {
                                                                  var tenant = context.Principal?.FindFirst("tid")
                                                                                      ?.Value;
                                                                  if (!string.Equals(tenant,
                                                                                     identity.TenantId,
                                                                                     StringComparison.Ordinal))
                                                                  {
                                                                    context.Fail($"Token tenant '{tenant}' is not the configured tenant");
                                                                  }

                                                                  return Task.CompletedTask;
                                                                },
                                           };
                            }
                          });
  }

  private static void AddUnvalidatedTokens(IServiceCollection services,
                                           IdentityOptions    identity)
  {
    if (!string.IsNullOrWhiteSpace(identity.Authority))
    {
      throw new InvalidOperationException($"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.Authority)} is set while " +
                                          $"{nameof(IdentityOptions.ValidateTokens)} is false: tokens would not be validated against it");
    }

    ThrowIfNoClaims(identity);

    // The proxy writing the tokens is trusted with their claims: neither signature, issuer, audience nor lifetime is checked
    services.AddAuthentication()
            .AddJwtBearer(jwt =>
                          {
                            jwt.MapInboundClaims = false;
                            jwt.TokenValidationParameters = new TokenValidationParameters
                                                            {
                                                              ValidateIssuer           = false,
                                                              ValidateAudience         = false,
                                                              ValidateIssuerSigningKey = false,
                                                              ValidateLifetime         = false,
                                                              RequireExpirationTime    = false,
                                                              RequireSignedTokens      = false,
                                                              SignatureValidator = (token,
                                                                                    _) => new JsonWebToken(token),
                                                            };
                          });
  }

  private static void ThrowIfNoClaims(IdentityOptions identity)
  {
    if (string.IsNullOrWhiteSpace(identity.SubjectClaim) || string.IsNullOrWhiteSpace(identity.RolesClaim))
    {
      throw new InvalidOperationException($"{IdentityOptions.SettingSection}:{nameof(IdentityOptions.SubjectClaim)} and " +
                                          $"{nameof(IdentityOptions.RolesClaim)} cannot be empty");
    }
  }
}
