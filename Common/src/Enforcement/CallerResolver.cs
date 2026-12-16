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
using ArmoniK.Core.Base;
using ArmoniK.Core.Base.DataStructures;
using ArmoniK.Core.Common.Injection.Options;

using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Primitives;
using Microsoft.IdentityModel.Protocols;
using Microsoft.IdentityModel.Protocols.OpenIdConnect;

namespace ArmoniK.Core.Common.Enforcement;

/// <summary>
///   Derives the caller of a request from the credential presented: a token, a client certificate forwarded by the
///   ingress, or a user written by a trusted proxy, never more than one. Only the credentials of the selected methods are
///   read: the others are ignored
/// </summary>
public class CallerResolver : IHealthCheckProvider
{
  private const string BearerPrefix = "Bearer ";

  private readonly CallerAuthentication               authentication_;
  private readonly IOptionsMonitor<JwtBearerOptions>? jwt_;
  private readonly IdentityOptions                    options_;

  /// <summary>
  ///   Build the resolver
  /// </summary>
  /// <param name="authorization">Options of the authorization, selecting the methods callers authenticate with</param>
  /// <param name="options">Options of the identification of callers</param>
  /// <param name="jwt">Options of the token validation, null when tokens are not validated</param>
  public CallerResolver(AuthorizationOptions               authorization,
                        IdentityOptions                    options,
                        IOptionsMonitor<JwtBearerOptions>? jwt = null)
  {
    authentication_ = authorization.Authentication;
    options_        = options;
    jwt_            = jwt;
  }

  private bool AcceptsTokens
    => authentication_.HasFlag(CallerAuthentication.Token);

  private bool AcceptsCertificates
    => authentication_.HasFlag(CallerAuthentication.Cert);

  private bool AcceptsHeaders
    => authentication_.HasFlag(CallerAuthentication.Headers);

  /// <summary>
  ///   What a request without credential is answered, naming the selected methods only
  /// </summary>
  public string MissingCredential
  {
    get
    {
      var credentials = new List<string>();
      if (AcceptsTokens)
      {
        credentials.Add("token");
      }

      if (AcceptsCertificates)
      {
        credentials.Add("client certificate");
      }

      if (AcceptsHeaders)
      {
        credentials.Add("user authenticated by the proxy");
      }

      return $"A {string.Join(" or a ", credentials)} is required";
    }
  }

  /// <summary>
  ///   The metadata of the authority tokens are validated against, null when tokens are not validated against one
  /// </summary>
  private IConfigurationManager<OpenIdConnectConfiguration>? Metadata
    => AcceptsTokens && options_.ValidateTokens && !string.IsNullOrWhiteSpace(options_.Authority)
         ? jwt_?.Get(JwtBearerDefaults.AuthenticationScheme)
               .ConfigurationManager
         : null;

  /// <inheritdoc />
  /// <remarks>
  ///   Ready once the metadata of the authority was read: before, no token can be validated. Started and alive while
  ///   the authority cannot be reached, since a restart would not reach it either.
  /// </remarks>
  public async Task<HealthCheckResult> Check(HealthCheckTag tag)
  {
    if (tag != HealthCheckTag.Readiness || Metadata is not
        {
        } metadata)
    {
      return HealthCheckResult.Healthy();
    }

    try
    {
      await metadata.GetConfigurationAsync(CancellationToken.None)
                    .ConfigureAwait(false);
      return HealthCheckResult.Healthy();
    }
    catch (Exception e)
    {
      return HealthCheckResult.Unhealthy("The metadata of the token authority could not be read",
                                         e);
    }
  }

  /// <summary>
  ///   Derive the caller of a request
  /// </summary>
  /// <param name="context">The request</param>
  /// <returns>The caller, null when the request carries no credential of a selected method</returns>
  /// <exception cref="FormatException">
  ///   The credential is invalid, or a token and a certificate were both presented while both methods are selected
  /// </exception>
  public async Task<AuthenticatedCaller?> ResolveAsync(HttpContext context)
  {
    // A header of a method not selected is not read: a proxy may add one, such as its own certificate to token callers
    var hasToken = AcceptsTokens && context.Request.Headers.Authorization.ToString()
                                           .StartsWith(BearerPrefix,
                                                       StringComparison.OrdinalIgnoreCase);
    var certificate = AcceptsCertificates
                        ? context.Request.Headers[options_.CertificateHeader]
                                 .ToString()
                        : "";
    var hasCertificate = !string.IsNullOrEmpty(certificate);
    var user = AcceptsHeaders
                 ? context.Request.Headers[options_.UserHeader]
                 : StringValues.Empty;
    var roles = AcceptsHeaders
                  ? context.Request.Headers[options_.RolesHeader]
                  : StringValues.Empty;
    // Roles without a user are a proxy that lost the user: refused rather than taken as no credential
    var hasProxy = user.Any(value => !string.IsNullOrEmpty(value)) || roles.Any(value => !string.IsNullOrEmpty(value));

    if (new[]
        {
          hasToken,
          hasCertificate,
          hasProxy,
        }.Count(presented => presented) > 1)
    {
      throw new FormatException("A request presents a single credential: a token, a client certificate or a user authenticated by the proxy");
    }

    if (hasProxy)
    {
      return ProxyIdentity.FromHeaders(user.ToArray(),
                                       roles);
    }

    if (hasToken)
    {
      // Read first: the token handler answers a token it cannot check, without the keys of the authority, as invalid,
      // while it says nothing of the caller. Throws when the metadata cannot be read, answered as unavailable.
      if (Metadata is
          {
          } metadata)
      {
        await metadata.GetConfigurationAsync(context.RequestAborted)
                      .ConfigureAwait(false);
      }

      var result = await context.AuthenticateAsync(JwtBearerDefaults.AuthenticationScheme)
                                .ConfigureAwait(false);

      if (!result.Succeeded)
      {
        throw new FormatException($"The token is invalid: {result.Failure?.Message ?? "it could not be validated"}");
      }

      return TokenIdentity.FromClaims(result.Principal,
                                      options_.SubjectClaim,
                                      options_.RolesClaim);
    }

    if (hasCertificate)
    {
      using var x509 = ForwardedClientCertificate.Parse(certificate);
      return CertificateIdentity.FromCertificate(x509);
    }

    return null;
  }
}
