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
using System.Linq.Expressions;

using ArmoniK.Api.gRPC.V1;
using ArmoniK.Api.gRPC.V1.Results;
using ArmoniK.Api.gRPC.V1.Sessions;

using FluentValidation;

namespace ArmoniK.Core.Common.gRPC.Validators;

/// <summary>
///   Validator for a request that names the session it acts on: the session id must not be empty.
/// </summary>
/// <typeparam name="TRequest">Type of the request</typeparam>
public abstract class SessionIdValidator<TRequest> : AbstractValidator<TRequest>
{
  /// <summary>
  ///   Initializes a validator that refuses an empty session id
  /// </summary>
  /// <param name="sessionId">The session id of the request</param>
  protected SessionIdValidator(Expression<Func<TRequest, string>> sessionId)
    => RuleFor(sessionId)
      .NotEmpty();
}

/// <summary>
///   Validator for <see cref="GetSessionRequest" />
/// </summary>
public sealed class GetSessionRequestValidator() : SessionIdValidator<GetSessionRequest>(r => r.SessionId);

/// <summary>
///   Validator for <see cref="CancelSessionRequest" />
/// </summary>
public sealed class CancelSessionRequestValidator() : SessionIdValidator<CancelSessionRequest>(r => r.SessionId);

/// <summary>
///   Validator for <see cref="PauseSessionRequest" />
/// </summary>
public sealed class PauseSessionRequestValidator() : SessionIdValidator<PauseSessionRequest>(r => r.SessionId);

/// <summary>
///   Validator for <see cref="ResumeSessionRequest" />
/// </summary>
public sealed class ResumeSessionRequestValidator() : SessionIdValidator<ResumeSessionRequest>(r => r.SessionId);

/// <summary>
///   Validator for <see cref="CloseSessionRequest" />
/// </summary>
public sealed class CloseSessionRequestValidator() : SessionIdValidator<CloseSessionRequest>(r => r.SessionId);

/// <summary>
///   Validator for <see cref="PurgeSessionRequest" />
/// </summary>
public sealed class PurgeSessionRequestValidator() : SessionIdValidator<PurgeSessionRequest>(r => r.SessionId);

/// <summary>
///   Validator for <see cref="DeleteSessionRequest" />
/// </summary>
public sealed class DeleteSessionRequestValidator() : SessionIdValidator<DeleteSessionRequest>(r => r.SessionId);

/// <summary>
///   Validator for <see cref="StopSubmissionRequest" />
/// </summary>
public sealed class StopSubmissionRequestValidator() : SessionIdValidator<StopSubmissionRequest>(r => r.SessionId);

/// <summary>
///   Validator for <see cref="CreateResultsMetaDataRequest" />
/// </summary>
public sealed class CreateResultsMetaDataRequestValidator() : SessionIdValidator<CreateResultsMetaDataRequest>(r => r.SessionId);

/// <summary>
///   Validator for <see cref="CreateResultsRequest" />
/// </summary>
public sealed class CreateResultsRequestValidator() : SessionIdValidator<CreateResultsRequest>(r => r.SessionId);

/// <summary>
///   Validator for <see cref="Session" />, the request of <c>Submitter.CancelSession</c>
/// </summary>
public sealed class SessionValidator() : SessionIdValidator<Session>(r => r.Id);
