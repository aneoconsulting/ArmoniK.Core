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
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace ArmoniK.Core.Common.Enforcement;

/// <summary>
///   Reads the client certificate from an <c>X-Forwarded-Client-Cert</c> header written as Envoy does, in its text or
///   JSON format (https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_conn_man/headers)
/// </summary>
/// <remarks>
///   The header must hold a single element: each proxy appends its own, and the first one of several may have been
///   written by the client itself, so the ingress verifying the certificate must reset the header. The certificate is
///   taken from <c>Cert</c>, never from <c>Chain</c>, and must match <c>Hash</c> when present.
/// </remarks>
public static class ForwardedClientCertificate
{
  private static readonly JsonSerializerOptions JsonOptions = new()
                                                              {
                                                                AllowDuplicateProperties = false,
                                                              };

  /// <summary>
  ///   Read the client certificate from the header
  /// </summary>
  /// <param name="header">Value of the header</param>
  /// <returns>The client certificate</returns>
  /// <exception cref="FormatException">The header is malformed, holds several elements, or no valid certificate</exception>
  public static X509Certificate2 Parse(string header)
  {
    var value = header.Trim();
    var elements = value.StartsWith('[') && value.EndsWith(']')
                     ? ParseJson(value)
                     : ParseText(value);

    if (elements.Count != 1)
    {
      throw new FormatException($"The forwarded client certificate header holds {elements.Count} elements, exactly one is required");
    }

    return Certificate(elements[0]);
  }

  private static List<Element> ParseJson(string value)
  {
    try
    {
      var elements = JsonSerializer.Deserialize<List<Element?>>(value,
                                                                JsonOptions) ?? [];
      return elements.ConvertAll(element => element ?? throw new FormatException("The forwarded client certificate header holds a null element"));
    }
    catch (JsonException e)
    {
      throw new FormatException("The forwarded client certificate header is not valid JSON",
                                e);
    }
  }

  /// <summary>
  ///   Read the text format: elements separated by <c>,</c>, each a list of <c>key=value</c> pairs separated by
  ///   <c>;</c>. A value holding <c>,</c>, <c>;</c> or <c>=</c> is double-quoted, so the header cannot be split on the
  ///   delimiters: each value is read up to the delimiter that ends it, then the next pair starts after that delimiter.
  /// </summary>
  private static List<Element> ParseText(string value)
  {
    var elements = new List<Element>();
    var current  = new Element();
    var position = 0;

    while (true)
    {
      // The key ends at the first '=' and holds no delimiter nor quote
      var equal = value.IndexOf('=',
                                position);
      if (equal <= position || value.AsSpan(position..equal)
                                    .IndexOfAny(";,\"") >= 0)
      {
        throw new FormatException($"The forwarded client certificate header has a malformed pair at position {position}");
      }

      var key = value[position..equal];
      var (pair, end) = equal + 1 < value.Length && value[equal + 1] == '"'
                          ? ReadQuotedValue(value,
                                            equal + 1)
                          : ReadUnquotedValue(value,
                                              equal + 1);

      if (key.Equals("Hash",
                     StringComparison.OrdinalIgnoreCase))
      {
        current.Hash = current.Hash is null
                         ? pair
                         : throw new FormatException("The forwarded client certificate header repeats Hash in an element");
      }
      else if (key.Equals("Cert",
                          StringComparison.OrdinalIgnoreCase))
      {
        // Only the text format URL-encodes the certificate
        current.Cert = current.Cert is null
                         ? Uri.UnescapeDataString(pair)
                         : throw new FormatException("The forwarded client certificate header repeats Cert in an element");
      }

      // end is the position of the delimiter after the value, ',' or ';', or the end of the header
      if (end == value.Length)
      {
        elements.Add(current);
        return elements;
      }

      if (value[end] == ',')
      {
        elements.Add(current);
        current = new Element();
      }

      position = end + 1;
    }
  }

  /// <summary>
  ///   Read an unquoted value, up to the next <c>;</c> or <c>,</c>
  /// </summary>
  /// <returns>The value, and the position of the delimiter after it or the length of the header</returns>
  private static (string Value, int End) ReadUnquotedValue(string value,
                                                           int    start)
  {
    var end = value.IndexOfAny([';', ','],
                               start);
    if (end < 0)
    {
      end = value.Length;
    }

    // The key ends at the first '=', so one in the value is unambiguous: Envoy writes By and URI unquoted
    var quote = value.IndexOf('"',
                              start,
                              end - start);
    if (quote >= 0)
    {
      throw new FormatException($"The forwarded client certificate header has an unquoted value with '\"' at position {quote}");
    }

    return (value[start..end], end);
  }

  /// <summary>
  ///   Read a quoted value starting at its opening quote, up to its closing quote, which must be followed by
  ///   <c>;</c>, <c>,</c> or the end of the header
  /// </summary>
  /// <returns>The unescaped value, and the position of the delimiter after it or the length of the header</returns>
  private static (string Value, int End) ReadQuotedValue(string value,
                                                         int    start)
  {
    var builder  = new StringBuilder();
    var position = start + 1;

    while (true)
    {
      var next = value.IndexOfAny(['"', '\\'],
                                  position);
      if (next < 0)
      {
        throw new FormatException($"The forwarded client certificate header has an unterminated quoted value at position {start}");
      }

      builder.Append(value,
                     position,
                     next - position);

      if (value[next] == '"')
      {
        position = next + 1;
        break;
      }

      // Envoy writes Subject and Issuer as RFC 2253 names, in which a backslash and a quote are escaped by a backslash.
      // Any other backslash is kept as is.
      if (next + 1 < value.Length && value[next + 1] is '"' or '\\')
      {
        builder.Append(value[next + 1]);
        position = next + 2;
      }
      else
      {
        builder.Append('\\');
        position = next + 1;
      }
    }

    if (position < value.Length && value[position] is not (';' or ','))
    {
      throw new FormatException($"The forwarded client certificate header has a character after a quoted value at position {position}");
    }

    return (builder.ToString(), position);
  }

  private static X509Certificate2 Certificate(Element element)
  {
    if (string.IsNullOrEmpty(element.Cert))
    {
      throw new FormatException("The forwarded client certificate header carries no Cert");
    }

    var pem = element.Cert;
    // Exactly one PEM block, labelled CERTIFICATE, with nothing else around it
    if (!PemEncoding.TryFind(pem,
                             out var fields) || pem[fields.Label] != "CERTIFICATE" || !string.IsNullOrWhiteSpace(pem[..fields.Location.Start]) ||
        !string.IsNullOrWhiteSpace(pem[fields.Location.End..]))
    {
      throw new FormatException("The forwarded client certificate is not a single PEM certificate");
    }

    var der = Convert.FromBase64String(pem[fields.Base64Data]);

    if (element.Hash is not null && !element.Hash.Equals(Convert.ToHexString(SHA256.HashData(der)),
                                                         StringComparison.OrdinalIgnoreCase))
    {
      throw new FormatException("The forwarded client certificate does not match its Hash");
    }

    try
    {
      return X509CertificateLoader.LoadCertificate(der);
    }
    catch (CryptographicException e)
    {
      throw new FormatException("The forwarded client certificate cannot be read",
                                e);
    }
  }

  /// <summary>
  ///   The fields of an element read by the control plane, the others are ignored
  /// </summary>
  private sealed class Element
  {
    [JsonPropertyName("hash")]
    public string? Hash { get; set; }

    [JsonPropertyName("cert")]
    public string? Cert { get; set; }
  }
}
