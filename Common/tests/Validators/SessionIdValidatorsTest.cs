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

using System.Collections.Generic;

using ArmoniK.Api.gRPC.V1;
using ArmoniK.Api.gRPC.V1.Results;
using ArmoniK.Api.gRPC.V1.Sessions;
using ArmoniK.Core.Common.gRPC.Validators;

using FluentValidation;
using FluentValidation.Results;

using NUnit.Framework;

namespace ArmoniK.Core.Common.Tests.Validators;

[TestFixture(TestOf = typeof(SessionIdValidator<>))]
public class SessionIdValidatorsTest
{
  private static IEnumerable<TestCaseData> Validators()
  {
    TestCaseData Case<TRequest>(IValidator<TRequest> validator,
                                TRequest             withSession,
                                TRequest             withoutSession)
      => new TestCaseData(withSession,
                          withoutSession,
                          validator).SetArgDisplayNames(typeof(TRequest).Name);

    yield return Case(new GetSessionRequestValidator(),
                      new GetSessionRequest
                      {
                        SessionId = "session",
                      },
                      new GetSessionRequest());
    yield return Case(new CancelSessionRequestValidator(),
                      new CancelSessionRequest
                      {
                        SessionId = "session",
                      },
                      new CancelSessionRequest());
    yield return Case(new PauseSessionRequestValidator(),
                      new PauseSessionRequest
                      {
                        SessionId = "session",
                      },
                      new PauseSessionRequest());
    yield return Case(new ResumeSessionRequestValidator(),
                      new ResumeSessionRequest
                      {
                        SessionId = "session",
                      },
                      new ResumeSessionRequest());
    yield return Case(new CloseSessionRequestValidator(),
                      new CloseSessionRequest
                      {
                        SessionId = "session",
                      },
                      new CloseSessionRequest());
    yield return Case(new PurgeSessionRequestValidator(),
                      new PurgeSessionRequest
                      {
                        SessionId = "session",
                      },
                      new PurgeSessionRequest());
    yield return Case(new DeleteSessionRequestValidator(),
                      new DeleteSessionRequest
                      {
                        SessionId = "session",
                      },
                      new DeleteSessionRequest());
    yield return Case(new StopSubmissionRequestValidator(),
                      new StopSubmissionRequest
                      {
                        SessionId = "session",
                      },
                      new StopSubmissionRequest());
    yield return Case(new CreateResultsMetaDataRequestValidator(),
                      new CreateResultsMetaDataRequest
                      {
                        SessionId = "session",
                      },
                      new CreateResultsMetaDataRequest());
    yield return Case(new CreateResultsRequestValidator(),
                      new CreateResultsRequest
                      {
                        SessionId = "session",
                      },
                      new CreateResultsRequest());
    yield return Case(new SessionValidator(),
                      new Session
                      {
                        Id = "session",
                      },
                      new Session());
  }

  [Test]
  [TestCaseSource(nameof(Validators))]
  public void SessionIdShouldBeRequired(object     withSession,
                                        object     withoutSession,
                                        IValidator validator)
  {
    Assert.That(validator.Validate(new ValidationContext<object>(withSession))
                         .IsValid,
                Is.True);

    var refused = validator.Validate(new ValidationContext<object>(withoutSession));
    Assert.That(refused.IsValid,
                Is.False);
    Assert.That(refused.Errors,
                Has.Exactly(1)
                   .Matches<ValidationFailure>(failure => failure.PropertyName is "SessionId" or "Id"));
  }
}
