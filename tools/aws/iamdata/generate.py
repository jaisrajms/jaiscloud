#!/usr/bin/env python3
"""Generate the embedded AWS IAM authorization data tables.

The tables are derived from two public machine-readable AWS sources plus the
AWS IAM User Guide:

* AWS Service Authorization Reference (https://servicereference.us-east-1.amazonaws.com/)
  for service names, action/resource/condition-key relationships, operation
  authorization, and ARN formats;
* botocore's service models, pinned at version 1.44.22, for request member
  shapes, REST routes and no-auth operation metadata;
* the AWS IAM User Guide global condition keys page for global condition keys.

Usage:
    python3 tools/aws/iamdata/generate.py             # regenerate tables (network)
    python3 tools/aws/iamdata/generate.py --check     # offline validation/checksums
    python3 tools/aws/iamdata/generate.py --botocore-dir DIR
    python3 tools/aws/iamdata/generate.py --source-dir DIR

`--botocore-dir` points to an extracted botocore `data` directory (or a
directory containing `botocore/data`). `--source-dir` points to a directory of
saved Service Authorization Reference JSON files (`<namespace>.json`) and
optionally `global-condition-keys.html`.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import html
import json
import os
import re
import shutil
import sys
import tempfile
import urllib.request
import zipfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
OUTPUT_DIR = REPO_ROOT / "internal/aws/authz/data"
INVENTORY_PATH = REPO_ROOT / "docs/aws/conformance/inventory.csv"

BOTOCORE_VERSION = "1.44.22"
BOTOCORE_WHEEL_URL = (
    "https://files.pythonhosted.org/packages/86/20/"
    "8221d03c7af7a8f8a6f323858938fdcd63ec81cbff7de9409a360f3b1834/"
    "botocore-1.44.22-py3-none-any.whl"
)
BOTOCORE_WHEEL_SHA256 = "fa327eefd8859c23fd0c0bc9868044f7ae60c180044c88fca077f54d37679d54"
SERVICE_REFERENCE_INDEX = "https://servicereference.us-east-1.amazonaws.com/"
SERVICE_REFERENCE_URL = "https://servicereference.us-east-1.amazonaws.com/v1/{ns}/{ns}.json"
GLOBAL_KEYS_PAGE = (
    "https://docs.aws.amazon.com/IAM/latest/UserGuide/"
    "reference_policies_condition-keys.html"
)
GENERATOR_NAME = "tools/aws/iamdata/generate.py"

TABLE_FILES = (
    "iam-authorized-actions.json",
    "iam-condition-keys.json",
    "iam-global-condition-keys.json",
    "iam-no-auth-operations.json",
    "iam-passed-roles.json",
    "iam-request-resources.json",
    "iam-returned-only-if.json",
    "iam-service-namespaces.json",
    "known-unmapped.json",
    "request-condition-keys.json",
    "rest-routes.json",
)
CHECKSUM_FILE = "checksums.json"

# Wire service names as used by the AWS adapter, mapped to the IAM namespace
# used by AWS Service Authorization Reference and the botocore models whose
# request shapes describe their operations.
WIRE_SERVICES = {
    "account": {"namespace": "account", "models": ["account"]},
    "acm": {"namespace": "acm", "models": ["acm"]},
    "acm-pca": {"namespace": "acm-pca", "models": ["acm-pca"]},
    "apigateway": {"namespace": "apigateway", "models": ["apigateway"]},
    "athena": {"namespace": "athena", "models": ["athena"]},
    "backup": {"namespace": "backup", "models": ["backup"]},
    "cloudformation": {"namespace": "cloudformation", "models": ["cloudformation"]},
    "cloudfront": {"namespace": "cloudfront", "models": ["cloudfront"]},
    "cognito-identity": {"namespace": "cognito-identity", "models": ["cognito-identity"]},
    "cognito-idp": {"namespace": "cognito-idp", "models": ["cognito-idp"]},
    "config": {"namespace": "config", "models": ["config"]},
    "dynamodb": {"namespace": "dynamodb", "models": ["dynamodb"]},
    "dynamodbstreams": {"namespace": "dynamodb", "models": ["dynamodbstreams"]},
    "ec2": {"namespace": "ec2", "models": ["ec2"]},
    "ecr": {"namespace": "ecr", "models": ["ecr"]},
    "ecs": {"namespace": "ecs", "models": ["ecs"]},
    "eks": {"namespace": "eks", "models": ["eks"]},
    "elasticache": {"namespace": "elasticache", "models": ["elasticache"]},
    "elasticloadbalancing": {"namespace": "elasticloadbalancing", "models": ["elbv2"]},
    "email": {"namespace": "ses", "models": ["ses"]},
    "emr": {"namespace": "elasticmapreduce", "models": ["emr"]},
    "emr-containers": {"namespace": "emr-containers", "models": ["emr-containers"]},
    "events": {"namespace": "events", "models": ["events"]},
    "execute-api": {"namespace": "execute-api", "models": []},
    "firehose": {"namespace": "firehose", "models": ["firehose"]},
    "glue": {"namespace": "glue", "models": ["glue"]},
    "iam": {"namespace": "iam", "models": ["iam"]},
    "kinesis": {"namespace": "kinesis", "models": ["kinesis"]},
    "kms": {"namespace": "kms", "models": ["kms"]},
    "lambda": {"namespace": "lambda", "models": ["lambda"]},
    "logs": {"namespace": "logs", "models": ["logs"]},
    "monitoring": {"namespace": "cloudwatch", "models": ["cloudwatch"]},
    "rds": {"namespace": "rds", "models": ["rds"]},
    "redshift": {"namespace": "redshift", "models": ["redshift"]},
    "redshift-data": {"namespace": "redshift-data", "models": ["redshift-data"]},
    "redshift-serverless": {"namespace": "redshift-serverless", "models": ["redshift-serverless"]},
    "resource-groups": {"namespace": "resource-groups", "models": ["resource-groups"]},
    "route53": {"namespace": "route53", "models": ["route53"]},
    "s3": {"namespace": "s3", "models": ["s3", "s3control"]},
    "secretsmanager": {"namespace": "secretsmanager", "models": ["secretsmanager"]},
    "sns": {"namespace": "sns", "models": ["sns"]},
    "sqs": {"namespace": "sqs", "models": ["sqs"]},
    "ssm": {"namespace": "ssm", "models": ["ssm"]},
    "states": {"namespace": "states", "models": ["stepfunctions"]},
    "sts": {"namespace": "sts", "models": ["sts"]},
    "tagging": {"namespace": "tag", "models": ["resourcegroupstaggingapi"]},
}

# Adapter operation names that differ from the AWS API operation name.
OPERATION_ALIASES = {
    "glue:DeleteTableVersions": "BatchDeleteTableVersion",
    "lambda:InvokeFunction": "Invoke",
    "s3:ListObjectsV1": "ListObjects",
}

# Action overrides documented by AWS when the Service Authorization Reference
# does not list the operation name directly.
ACTION_OVERRIDES = {
    # S3 API: DeleteBucketLogging is authorized by s3:PutBucketLogging.
    "s3:DeleteBucketLogging": ["s3:PutBucketLogging"],
}

# Operations whose request members come from another botocore operation shape
# when the adapter uses an AWS API operation name botocore does not model.
MEMBER_SHAPE_ALIASES = {
    "s3:DeleteBucketLogging": "PutBucketLogging",
}

# Inventory operations that are deliberately not mapped to an IAM action,
# keyed by IAM namespace and adapter operation name.
KNOWN_UNMAPPED = {
    "ecr:DescribeRepositoriesForReplication": (
        "emulator-specific replication listing route; no matching AWS IAM action "
        "is published in the Service Authorization Reference"
    ),
    "lambda:GetFunctionCodeZip": (
        "internal code-download operation used by the admin endpoint and executors; "
        "not an AWS Lambda API action"
    ),
    "lambda:GetLayerCodeZip": (
        "internal code-download operation used by the admin endpoint and executors; "
        "not an AWS Lambda API operation"
    ),
}

PERMISSIONLESS_OPERATIONS = ["sts:GetCallerIdentity", "sts:GetSessionToken"]

# Sources accepted in iam-returned-only-if.json. Automatic entries combine the
# Service Authorization Reference AuthorizedActions list with a botocore
# response member documentation statement that the member is returned only
# with a permission; explicit entries document provider/AWS API specifics and
# carry their citation in the evidence text.
RETURNED_ONLY_IF_SOURCES = {
    "aws-service-reference+botocore-documentation",
    "service-specific",
}
RETURNED_ONLY_IF_FIELD_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
RETURNED_ONLY_IF_HEADER_RE = re.compile(r"^[0-9A-Za-z!#$%&'*+.^_`|~-]+$")
RETURNED_ONLY_IF_ACTION_RE = re.compile(r"^[a-z0-9][a-z0-9-]*:[A-Za-z0-9]+$")


def valid_response_path(path: str) -> bool:
    """Return True for the dot/[]/.* response-field path grammar."""
    if not isinstance(path, str) or not path or path != path.strip():
        return False
    for segment in path.split("."):
        if not segment:
            return False
        if segment == "*":
            continue
        base = segment
        if base.endswith("[]"):
            base = base[:-2]
        elif base.endswith(".*"):
            base = base[:-2]
        if not base or "*" in base or "[" in base or "]" in base:
            return False
        if not RETURNED_ONLY_IF_FIELD_NAME_RE.match(base):
            return False
    return True


def response_path_has_wildcard(path: str) -> bool:
    for segment in (path or "").split("."):
        if segment == "*" or segment.endswith("[]") or segment.endswith(".*"):
            return True
    return False


def validate_returned_only_field(field: object, context: str) -> list[str]:
    errors = []
    if not isinstance(field, dict):
        return [f"{context}: field must be an object"]
    path = field.get("path", "")
    if not isinstance(path, str) or not valid_response_path(path):
        errors.append(f"{context}: invalid field path {path!r}")
    location = field.get("in")
    if location not in ("body", "header"):
        errors.append(f"{context}: field {path!r} has invalid in {location!r}")
    wire = field.get("wireName", "")
    if not isinstance(wire, str) or not wire.strip():
        errors.append(f"{context}: field {path!r} missing wireName")
    elif location == "header":
        if not RETURNED_ONLY_IF_HEADER_RE.match(wire):
            errors.append(f"{context}: field {path!r} has invalid header wireName {wire!r}")
        if isinstance(path, str) and response_path_has_wildcard(path):
            errors.append(f"{context}: header field {path!r} cannot use wildcard/list path segments")
    elif location == "body" and not RETURNED_ONLY_IF_FIELD_NAME_RE.match(wire):
        errors.append(f"{context}: field {path!r} has invalid body wireName {wire!r}")
    action = field.get("action", "")
    if not isinstance(action, str) or not RETURNED_ONLY_IF_ACTION_RE.match(action):
        errors.append(f"{context}: field {path!r} has invalid action {action!r}")
    source = field.get("source")
    if source not in RETURNED_ONLY_IF_SOURCES:
        errors.append(f"{context}: field {path!r} has invalid source {source!r}")
    evidence = field.get("evidence", "")
    if not isinstance(evidence, str) or not evidence.strip():
        errors.append(f"{context}: field {path!r} missing evidence")
    resource_path = field.get("resourcePath")
    if isinstance(path, str) and response_path_has_wildcard(path) and not resource_path:
        errors.append(f"{context}: collection field {path!r} requires resourcePath")
    if resource_path is not None:
        if not isinstance(resource_path, str) or not valid_response_path(resource_path):
            errors.append(f"{context}: field {path!r} has invalid resourcePath {resource_path!r}")
        elif response_path_has_wildcard(resource_path):
            errors.append(f"{context}: field {path!r} resourcePath {resource_path!r} cannot contain wildcards")
    return errors

# Service-specific returnedOnlyIf entries whose condition is not fully
# machine-derivable from the Service Authorization Reference plus botocore
# response documentation. Every entry carries source/evidence provenance.
# Operations are keyed by IAM namespace and adapter/AWS operation name; actions
# must exist in the Service Authorization Reference Actions list.
RETURNED_ONLY_IF_OVERRIDES = {
    "lambda:GetFunction": [
        {
            "path": "Configuration.Tags",
            "in": "body",
            "wireName": "Tags",
            "action": "lambda:ListTags",
            "source": "service-specific",
            "evidence": (
                "AWS Lambda GetFunction response Configuration includes Tags; the "
                "existing provider gate removes Configuration.Tags and top-level "
                "Tags unless lambda:ListTags is allowed (botocore lambda 2015-03-31 "
                "GetFunctionResponse.Tags documentation)."
            ),
        },
    ],
    "lambda:GetFunctionConfiguration": [
        {
            "path": "Tags",
            "in": "body",
            "wireName": "Tags",
            "action": "lambda:ListTags",
            "source": "service-specific",
            "evidence": (
                "AWS Lambda GetFunctionConfiguration response carries Tags; the "
                "existing provider gate removes Tags unless lambda:ListTags is "
                "allowed (wire response shape retained by the control-services wave)."
            ),
        },
    ],
    "s3:GetObject": [
        {
            "path": "ObjectLockMode",
            "in": "header",
            "wireName": "x-amz-object-lock-mode",
            "action": "s3:GetObjectRetention",
            "source": "service-specific",
            "evidence": (
                "AWS S3 GetObject/HeadObject object-lock headers are returned only "
                "with s3:GetObjectRetention; botocore s3 GetObjectOutput.ObjectLockMode "
                "and HeadObjectOutput.ObjectLockMode documentation."
            ),
        },
        {
            "path": "ObjectLockRetainUntilDate",
            "in": "header",
            "wireName": "x-amz-object-lock-retain-until-date",
            "action": "s3:GetObjectRetention",
            "source": "service-specific",
            "evidence": (
                "AWS S3 object-lock retain-until-date header is returned only with "
                "s3:GetObjectRetention; botocore s3 HeadObjectOutput.ObjectLockRetainUntilDate "
                "documentation and GetObject response header reference."
            ),
        },
        {
            "path": "ObjectLockLegalHoldStatus",
            "in": "header",
            "wireName": "x-amz-object-lock-legal-hold",
            "action": "s3:GetObjectLegalHold",
            "source": "service-specific",
            "evidence": (
                "AWS S3 x-amz-object-lock-legal-hold is returned only to callers with "
                "s3:GetObjectLegalHold; botocore s3 HeadObjectOutput.ObjectLockLegalHoldStatus "
                "documentation and GetObject response header reference."
            ),
        },
        {
            "path": "TagCount",
            "in": "header",
            "wireName": "x-amz-tagging-count",
            "action": "s3:GetObjectTagging",
            "source": "service-specific",
            "evidence": (
                "AWS S3 x-amz-tagging-count is returned when the caller has permission "
                "to read object tags (s3:GetObjectTagging); botocore s3 "
                "GetObjectOutput.TagCount documentation and S3 GetObject API reference."
            ),
        },
    ],
    "s3:HeadObject": [
        {
            "path": "ObjectLockMode",
            "in": "header",
            "wireName": "x-amz-object-lock-mode",
            "action": "s3:GetObjectRetention",
            "source": "service-specific",
            "evidence": (
                "AWS S3 HeadObject exposes x-amz-object-lock-mode only with "
                "s3:GetObjectRetention; botocore s3 HeadObjectOutput.ObjectLockMode "
                "documentation."
            ),
        },
        {
            "path": "ObjectLockRetainUntilDate",
            "in": "header",
            "wireName": "x-amz-object-lock-retain-until-date",
            "action": "s3:GetObjectRetention",
            "source": "service-specific",
            "evidence": (
                "AWS S3 HeadObject exposes x-amz-object-lock-retain-until-date only with "
                "s3:GetObjectRetention; botocore s3 "
                "HeadObjectOutput.ObjectLockRetainUntilDate documentation."
            ),
        },
        {
            "path": "ObjectLockLegalHoldStatus",
            "in": "header",
            "wireName": "x-amz-object-lock-legal-hold",
            "action": "s3:GetObjectLegalHold",
            "source": "service-specific",
            "evidence": (
                "AWS S3 HeadObject exposes x-amz-object-lock-legal-hold only with "
                "s3:GetObjectLegalHold; botocore s3 "
                "HeadObjectOutput.ObjectLockLegalHoldStatus documentation."
            ),
        },
        {
            "path": "TagCount",
            "in": "header",
            "wireName": "x-amz-tagging-count",
            "action": "s3:GetObjectTagging",
            "source": "service-specific",
            "evidence": (
                "AWS S3 HeadObject exposes x-amz-tagging-count when the caller has "
                "permission to read object tags (s3:GetObjectTagging); botocore s3 "
                "HeadObjectOutput.TagCount documentation."
            ),
        },
    ],
    "secretsmanager:BatchGetSecretValue": [
        {
            "path": "SecretValues[].SecretString",
            "in": "body",
            "wireName": "SecretString",
            "action": "secretsmanager:GetSecretValue",
            "resourcePath": "ARN",
            "source": "service-specific",
            "evidence": (
                "AWS Secrets Manager BatchGetSecretValue API reference Required "
                "permissions: BatchGetSecretValue and GetSecretValue for each secret; "
                "botocore secretsmanager BatchGetSecretValue SecretValueEntry SecretString "
                "and item ARN used for per-secret authorization."
            ),
        },
        {
            "path": "SecretValues[].SecretBinary",
            "in": "body",
            "wireName": "SecretBinary",
            "action": "secretsmanager:GetSecretValue",
            "resourcePath": "ARN",
            "source": "service-specific",
            "evidence": (
                "AWS Secrets Manager BatchGetSecretValue API reference Required "
                "permissions: BatchGetSecretValue and GetSecretValue for each secret; "
                "botocore secretsmanager BatchGetSecretValue SecretValueEntry SecretBinary "
                "and item ARN used for per-secret authorization."
            ),
        },
    ],
}

# Response members documented by botocore but intentionally excluded from
# returnedOnlyIf metadata: the emulator's S3 object model/provider does not
# store or emit event-hold state, so gating these headers would describe fields
# that cannot exist on the wire. Keep them out until provider fields exist.
RETURNED_ONLY_IF_EXCLUDED = {
    "s3:GetObject": {
        "ObjectLockEventHold",
        "ObjectLockEventHoldDurationDays",
        "ObjectLockEventHoldDurationYears",
    },
    "s3:HeadObject": {
        "ObjectLockEventHold",
        "ObjectLockEventHoldDurationDays",
        "ObjectLockEventHoldDurationYears",
    },
}

HTTP_METHODS = {"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"}

# Request member fields that pass an IAM role to a service. This is derived
# from explicit request member names and documented role members in botocore.
ROLE_MEMBER_RE = re.compile(r"(?i)role(arn|name)?s?(update|override)?$")
# EC2 CreateFlowLogs names the flow-log delivery role in
# DeliverLogsPermissionArn; the cross-account delivery field is not authorized
# through the operation's iam:PassRole context.
EXCLUDED_ROLE_MEMBERS = {
    ("ec2", "CreateFlowLogs", "DeliverCrossAccountRole"),
}
# Service Authorization Reference operation contexts that require a specific
# member-to-principal mapping when an operation lists several passed-to services.
EMR_RUN_JOB_FLOW_PRINCIPALS = {
    "AutoScalingRole": "application-autoscaling.amazonaws.com",
    "JobFlowRole": "ec2.amazonaws.com",
    "ServiceRole": "elasticmapreduce.amazonaws.com",
}
BUILTIN_ARN_VARS = {"Partition", "Region", "Account", "AccountId"}
GENERIC_SUFFIXES = (
    "withoutleadingslash",
    "withpath",
    "identifiers",
    "identifier",
    "names",
    "arns",
    "name",
    "arn",
    "list",
    "path",
    "url",
    "ids",
    "id",
)
REQUIRED_GLOBAL_KEYS = {
    "aws:CalledVia",
    "aws:CurrentTime",
    "aws:PrincipalAccount",
    "aws:PrincipalArn",
    "aws:PrincipalTag/${TagKey}",
    "aws:PrincipalType",
    "aws:RequestTag/${TagKey}",
    "aws:RequestedRegion",
    "aws:ResourceAccount",
    "aws:ResourceTag/${TagKey}",
    "aws:SecureTransport",
    "aws:SourceAccount",
    "aws:SourceArn",
    "aws:SourceIp",
    "aws:TagKeys",
    "aws:ViaAWSService",
    "aws:userid",
    "aws:username",
}
MIN_GLOBAL_KEYS = 60
BOTOCORE_CACHE_MARKER = ".source.json"
SOURCE_DIR_INDEX = "index.json"
SOURCE_DIR_GLOBAL_KEYS = "global-condition-keys.html"


def fetch_bytes(url: str, timeout: int = 60) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "jaiscloud-iamdata/1"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def fetch_json(url: str) -> object:
    return json.loads(fetch_bytes(url).decode("utf-8"))


def read_source_file(source_dir: Path | None, name: str) -> str | None:
    """Read a saved source file when --source-dir is supplied; missing files are fatal."""
    if source_dir is None:
        return None
    path = source_dir / name
    if not path.is_file():
        raise SystemExit(
            f"error: required source file {name!r} is missing from --source-dir {source_dir}"
        )
    return path.read_text(encoding="utf-8")


def load_service_reference(namespace: str, source_dir: Path | None) -> dict:
    text = read_source_file(source_dir, f"{namespace}.json")
    if text is not None:
        return json.loads(text)
    return fetch_json(SERVICE_REFERENCE_URL.format(ns=namespace))


def cache_marker_payload() -> dict:
    return {
        "version": BOTOCORE_VERSION,
        "wheel": BOTOCORE_WHEEL_URL,
        "sha256": BOTOCORE_WHEEL_SHA256,
    }


def cache_is_verified(target: Path) -> bool:
    marker = target / BOTOCORE_CACHE_MARKER
    if not (target / "sqs").is_dir() or not marker.is_file():
        return False
    try:
        return json.loads(marker.read_text(encoding="utf-8")) == cache_marker_payload()
    except (OSError, ValueError):
        return False


def extract_wheel_atomic(wheel: Path, target: Path, marker_payload: dict) -> None:
    """Extract botocore data from a verified wheel into target atomically."""
    cache = target.parent
    cache.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(prefix=target.name + ".tmp-", dir=cache))
    try:
        with zipfile.ZipFile(wheel) as zf:
            for member in zf.namelist():
                if not member.startswith("botocore/data/"):
                    continue
                rel = member[len("botocore/data/"):]
                if not rel or rel.endswith("/"):
                    continue
                out = tmp / rel
                out.parent.mkdir(parents=True, exist_ok=True)
                out.write_bytes(zf.read(member))
        (tmp / BOTOCORE_CACHE_MARKER).write_text(
            json.dumps(marker_payload, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        if target.exists():
            shutil.rmtree(target)
        os.replace(tmp, target)
    finally:
        if tmp.exists():
            shutil.rmtree(tmp, ignore_errors=True)


def find_botocore_data_dir(arg: str | None) -> Path:
    if arg:
        p = Path(arg)
        candidates = [p / "botocore" / "data", p / "data", p]
        for candidate in candidates:
            if candidate.is_dir() and (candidate / "sqs").is_dir():
                return candidate
        raise SystemExit(f"error: --botocore-dir {arg!r} does not contain botocore service data")
    cache = Path(os.environ.get("JAISCLOUD_IAMDATA_CACHE", tempfile.gettempdir() + "/jaiscloud-iamdata-cache"))
    target = cache / f"botocore-{BOTOCORE_VERSION}"
    if cache_is_verified(target):
        return target
    cache.mkdir(parents=True, exist_ok=True)
    wheel = cache / f"botocore-{BOTOCORE_VERSION}.whl"
    if not wheel.exists():
        print(f"downloading pinned botocore {BOTOCORE_VERSION} wheel...", file=sys.stderr)
        tmp_wheel = cache / f".{wheel.name}.download-{os.getpid()}"
        tmp_wheel.write_bytes(fetch_bytes(BOTOCORE_WHEEL_URL, timeout=180))
        os.replace(tmp_wheel, wheel)
    digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
    if digest != BOTOCORE_WHEEL_SHA256:
        raise SystemExit(
            f"error: botocore wheel checksum mismatch: got {digest}, expected {BOTOCORE_WHEEL_SHA256}"
        )
    extract_wheel_atomic(wheel, target, cache_marker_payload())
    if not cache_is_verified(target):
        raise SystemExit("error: extracted botocore cache failed verification")
    return target


def pinned_botocore_provenance() -> dict:
    return {
        "botocoreSource": "pinned-wheel",
        "botocoreVersion": BOTOCORE_VERSION,
        "botocoreWheel": BOTOCORE_WHEEL_URL,
        "botocoreWheelSha256": BOTOCORE_WHEEL_SHA256,
    }


def local_botocore_fingerprint(data_dir: Path) -> str:
    """Stable content fingerprint of the botocore service-2 model files."""
    digest = hashlib.sha256()
    for model_dir in sorted(p for p in data_dir.iterdir() if p.is_dir()):
        versions = []
        for child in sorted(p for p in model_dir.iterdir() if p.is_dir()):
            for filename in ("service-2.json", "service-2.json.gz"):
                path = child / filename
                if path.exists():
                    versions.append(path)
                    break
        if not versions:
            continue
        path = versions[-1]
        raw = path.read_bytes()
        digest.update(str(path.relative_to(data_dir)).encode("utf-8"))
        digest.update(b"\0")
        digest.update(raw)
        digest.update(b"\0")
    return digest.hexdigest()


def local_botocore_provenance(data_dir: Path) -> dict:
    return {
        "botocoreSource": "local-dir",
        "botocoreVersion": "unverified-local",
        "botocoreFingerprint": local_botocore_fingerprint(data_dir),
    }


class Botocore:
    def __init__(self, data_dir: Path, provenance: dict | None = None):
        self.data_dir = data_dir
        self.provenance = dict(provenance) if provenance is not None else pinned_botocore_provenance()
        self._models: dict[str, tuple[str, dict]] = {}

    def locate_model(self, model_name: str) -> tuple[str, Path] | None:
        d = self.data_dir / model_name
        if not d.is_dir():
            return None
        versions = []
        for child in sorted(d.iterdir()):
            if not child.is_dir():
                continue
            if (child / "service-2.json.gz").exists() or (child / "service-2.json").exists():
                versions.append(child)
        if not versions:
            return None
        chosen = versions[-1]
        return chosen.name, chosen

    def load(self, model_name: str) -> tuple[str, dict]:
        if model_name in self._models:
            return self._models[model_name]
        located = self.locate_model(model_name)
        if located is None:
            raise KeyError(model_name)
        version, path = located
        gz = path / "service-2.json.gz"
        if gz.exists():
            raw = gzip.decompress(gz.read_bytes())
        else:
            raw = (path / "service-2.json").read_bytes()
        model = json.loads(raw)
        self._models[model_name] = (version, model)
        return version, model

    def model_names(self) -> list[str]:
        names = []
        for child in sorted(self.data_dir.iterdir()):
            if child.is_dir() and self.locate_model(child.name) is not None:
                names.append(child.name)
        return names


def model_metadata(model: dict) -> dict:
    return model.get("metadata", {})


def model_protocol(model: dict) -> str:
    return str(model_metadata(model).get("protocol") or "")


def model_credential_scope(model: dict) -> str:
    meta = model_metadata(model)
    return str(meta.get("signingName") or meta.get("endpointPrefix") or "")


def last_field(path: str) -> str:
    cleaned = path.replace("[].", ".").replace(".*.", ".")
    pieces = [p for p in cleaned.split(".") if p]
    if not pieces:
        return ""
    return pieces[-1].replace("[]", "").replace("*", "")


def normalize_identifier(value: str) -> str:
    return re.sub(r"[^a-z0-9]", "", value.lower())


def identifier_stem(value: str) -> str:
    n = normalize_identifier(value)
    changed = True
    while changed:
        changed = False
        for suffix in GENERIC_SUFFIXES:
            if n.endswith(suffix) and len(n) > len(suffix):
                n = n[: -len(suffix)]
                changed = True
                break
    return n


def walk_leaves(model: dict, shape_name: str) -> list[dict]:
    """Flatten a botocore input shape into scalar/list/map leaf member paths."""
    shapes = model.get("shapes", {})
    leaves: list[dict] = []

    def visit(name: str, path: str, stack: tuple[str, ...], depth: int,
              location: str | None, location_name: str | None, doc_prefix: str):
        shape = shapes.get(name)
        if not isinstance(shape, dict) or depth > 6 or name in stack:
            return
        stack = stack + (name,)
        stype = shape.get("type")
        if stype == "structure":
            members = shape.get("members", {})
            for member_name in sorted(members):
                member = members[member_name]
                member_shape_name = member.get("shape")
                member_shape = shapes.get(member_shape_name, {})
                member_path = f"{path}.{member_name}" if path else member_name
                member_loc = member.get("location") or (location if path else None)
                member_loc_name = member.get("locationName") or location_name
                member_doc = member.get("documentation") or member_shape.get("documentation") or ""
                mtype = member_shape.get("type")
                if mtype == "structure":
                    visit(member_shape_name, member_path, stack, depth + 1,
                          member_loc, member_loc_name, member_doc or doc_prefix)
                elif mtype == "list":
                    elem_name = member_shape.get("member", {}).get("shape")
                    elem_shape = shapes.get(elem_name, {})
                    etype = elem_shape.get("type")
                    if etype == "structure":
                        visit(elem_name, member_path + "[]", stack, depth + 1,
                              member_loc, member_loc_name, member_doc or doc_prefix)
                    elif etype in ("map",):
                        visit(elem_name, member_path + "[]", stack, depth + 1,
                              member_loc, member_loc_name, member_doc or doc_prefix)
                    else:
                        leaves.append({
                            "path": member_path + "[]",
                            "name": member_name,
                            "shapeName": elem_name or "",
                            "type": etype or "",
                            "enum": elem_shape.get("enum", []),
                            "pattern": elem_shape.get("pattern", ""),
                            "location": member_loc or "body",
                            "locationName": member_loc_name or member_name,
                            "documentation": (member_doc or doc_prefix or ""),
                        })
                elif mtype == "map":
                    value_name = member_shape.get("value", {}).get("shape")
                    value_shape = shapes.get(value_name, {})
                    vtype = value_shape.get("type")
                    if vtype == "structure":
                        visit(value_name, member_path + ".*", stack, depth + 1,
                              member_loc, member_loc_name, member_doc or doc_prefix)
                    else:
                        leaves.append({
                            "path": member_path + ".*",
                            "name": member_name,
                            "shapeName": value_name or "",
                            "type": vtype or "",
                            "enum": value_shape.get("enum", []),
                            "pattern": value_shape.get("pattern", ""),
                            "location": member_loc or "body",
                            "locationName": member_loc_name or member_name,
                            "documentation": (member_doc or doc_prefix or ""),
                        })
                else:
                    leaves.append({
                        "path": member_path,
                        "name": member_name,
                        "shapeName": member_shape_name or "",
                        "type": mtype or "",
                        "enum": member_shape.get("enum", []),
                        "pattern": member_shape.get("pattern", ""),
                        "location": member_loc or "body",
                        "locationName": member_loc_name or member_name,
                        "documentation": (member_doc or doc_prefix or ""),
                    })
        elif stype == "list":
            elem_name = shape.get("member", {}).get("shape")
            elem_shape = shapes.get(elem_name, {})
            etype = elem_shape.get("type")
            if etype == "structure":
                visit(elem_name, path + "[]", stack, depth + 1, location, location_name, doc_prefix)
            elif etype in ("string", "integer", "long", "boolean", "double", "float", "timestamp", "blob"):
                leaves.append({
                    "path": path + "[]",
                    "name": last_field(path),
                    "shapeName": elem_name or "",
                    "type": etype,
                    "enum": elem_shape.get("enum", []),
                    "pattern": elem_shape.get("pattern", ""),
                    "location": location or "body",
                    "locationName": location_name or last_field(path),
                    "documentation": doc_prefix or "",
                })
        elif stype == "map":
            value_name = shape.get("value", {}).get("shape")
            value_shape = shapes.get(value_name, {})
            vtype = value_shape.get("type")
            if vtype == "structure":
                visit(value_name, path + ".*", stack, depth + 1, location, location_name, doc_prefix)
            elif vtype:
                leaves.append({
                    "path": path + ".*",
                    "name": last_field(path),
                    "shapeName": value_name or "",
                    "type": vtype,
                    "enum": value_shape.get("enum", []),
                    "pattern": value_shape.get("pattern", ""),
                    "location": location or "body",
                    "locationName": location_name or last_field(path),
                    "documentation": doc_prefix or "",
                })
        elif stype:
            leaves.append({
                "path": path,
                "name": last_field(path),
                "shapeName": name,
                "type": stype,
                "enum": shape.get("enum", []),
                "pattern": shape.get("pattern", ""),
                "location": location or "body",
                "locationName": location_name or last_field(path),
                "documentation": doc_prefix or shape.get("documentation", ""),
            })

    input_shape = shapes.get(shape_name)
    if isinstance(input_shape, dict) and input_shape.get("type") == "structure":
        # Visit the input structure's members directly so top-level member
        # locations are preserved.
        visit(shape_name, "", (), 0, None, None, "")
    return sorted(leaves, key=lambda leaf: leaf["path"])


def operation_leaves(model: dict, operation_name: str) -> list[dict]:
    operation = model.get("operations", {}).get(operation_name)
    if not isinstance(operation, dict):
        return []
    input_ref = operation.get("input")
    if not isinstance(input_ref, dict):
        return []
    shape_name = input_ref.get("shape")
    if not shape_name:
        return []
    return walk_leaves(model, shape_name)


RETURNED_ONLY_DOC_ACTION_RE = re.compile(r"\b([a-z0-9][a-z0-9-]*:[A-Z][A-Za-z0-9]+)\b")
RETURNED_ONLY_DOC_PERMISSION_RE = re.compile(
    r"(?is)(?:"
    r"(?:only\s+returned|not\s+returned).{0,140}(?:permission|authoriz|allow)"
    r"|(?:returns?|returned).{0,90}only\s+if.{0,140}(?:permission|authoriz|allow)"
    r")"
)


def operation_output_leaves(model: dict, operation_name: str) -> list[dict]:
    operation = model.get("operations", {}).get(operation_name)
    if not isinstance(operation, dict):
        return []
    output_ref = operation.get("output")
    if not isinstance(output_ref, dict):
        return []
    shape_name = output_ref.get("shape")
    if not shape_name:
        return []
    return walk_leaves(model, shape_name)


def plain_documentation(raw: str) -> str:
    return " ".join(re.sub(r"<[^>]+>", " ", raw or "").split())


def normalize_response_field_path(path: str) -> str:
    path = (path or "").strip()
    while path.endswith(".*") or path.endswith("[]"):
        path = path[:-2]
    return path


def response_field_wire_name(leaf: dict, path: str) -> str:
    name = leaf.get("locationName") or ""
    if not name:
        name = last_field(path)
    return name


def derive_returned_only_fields(operation_actions: list[str], primary_action: str,
                                leaves: list[dict], model_name: str,
                                target_op: str) -> list[dict]:
    """Derive returnedOnlyIf fields from botocore output documentation.

    The document must explicitly state that the member is returned only with an
    IAM permission and name an extra action already present in the operation's
    Service Authorization Reference AuthorizedActions list.
    """
    extras = [a for a in operation_actions if a != primary_action and a != "iam:PassRole"]
    extra_set = set(extras)
    if not extra_set:
        return []
    out = []
    for leaf in leaves:
        doc = plain_documentation(leaf.get("documentation", "") or "")
        if not doc or not RETURNED_ONLY_DOC_PERMISSION_RE.search(doc):
            continue
        actions = [a for a in RETURNED_ONLY_DOC_ACTION_RE.findall(doc) if a in extra_set]
        if not actions:
            continue
        path = normalize_response_field_path(leaf.get("path", ""))
        if not path:
            continue
        location = leaf.get("location") or "body"
        in_kind = "header" if location == "header" else "body"
        wire_name = response_field_wire_name(leaf, path)
        evidence = (
            f"botocore {model_name} {target_op} {leaf.get('path', path)} documentation: "
            f"\"{doc[:280]}{'...' if len(doc) > 280 else ''}\" "
            f"(AWS Service Authorization Reference AuthorizedActions includes {', '.join(actions)})"
        )
        for action in sorted(set(actions)):
            out.append({
                "path": path,
                "in": in_kind,
                "wireName": wire_name,
                "action": action,
                "source": "aws-service-reference+botocore-documentation",
                "evidence": evidence,
            })
    return out


def returned_only_field_sort_key(field: dict) -> tuple:
    return (
        field.get("path", ""),
        field.get("in", ""),
        field.get("wireName", ""),
        field.get("action", ""),
    )


def looks_like_arn(leaf: dict) -> bool:
    if leaf.get("type") not in ("string", ""):
        return False
    name = leaf["name"].lower()
    if name.endswith(("arn", "arns", "arnlist", "arnslist")):
        return True
    if "arn:" in leaf.get("pattern", "").lower():
        return True
    return False


VARIABLE_SUFFIX_WORDS = {
    "url", "name", "names", "id", "ids", "identifier", "identifiers",
    "arn", "arns", "path", "value", "values", "list",
}
GENERIC_MEMBER_NAMES = {"name", "id", "key", "identifier", "arn", "url", "value"}


def value_kind(name: str) -> str:
    """Classify a variable or member name as name/id/arn/either/other."""
    n = normalize_identifier(name)
    for suffix in ("withoutleadingslash", "withpath"):
        if n.endswith(suffix) and len(n) > len(suffix):
            n = n[: -len(suffix)]
    if n.endswith(("identifier", "identifiers")):
        return "either"
    if n.endswith(("id", "ids")):
        return "id"
    if n.endswith(("name", "names")):
        return "name"
    if n.endswith(("arn", "arns")):
        return "arn"
    if n.endswith(("key", "keys")):
        return "key"
    return "other"


def member_value_kind(leaf: dict) -> str:
    field_kind = value_kind(last_field(leaf["path"]))
    if field_kind != "other":
        return field_kind
    return value_kind(leaf.get("shapeName", ""))


def kinds_compatible(var_kind: str, leaf_kind: str) -> bool:
    if var_kind in ("name", "id"):
        return leaf_kind not in ("name", "id") or leaf_kind == var_kind
    if var_kind == "either":
        return leaf_kind not in ("arn", "key")
    if var_kind == "arn":
        return leaf_kind in ("arn", "other", "either")
    return True


def variable_candidates(var: str, resource_type: str, leaves: list[dict]) -> tuple[dict | None, int]:
    """Return the best request member path filling an ARN template variable.

    Matching prefers no fill over a wrong fill: a Name-template variable never
    matches an Id member (or vice versa), and ARN members do not fill name
    variables unless the variable itself names an ARN.
    """
    if var in BUILTIN_ARN_VARS:
        return None, 0
    vnorm = normalize_identifier(var)
    vstem = identifier_stem(var)
    var_kind = value_kind(var)
    var_is_arn = var_kind == "arn"
    tstem = identifier_stem(resource_type.replace("-", ""))
    if vstem == "object" and resource_type.lower() in ("object", "accesspointobject", "objectversion"):
        for leaf in leaves:
            if last_field(leaf["path"]) == "Key" and "." not in leaf["path"]:
                return leaf, 98
    best: tuple[int, int, str, dict] | None = None
    for leaf in leaves:
        if leaf.get("type") not in ("string", "integer", "long", ""):
            continue
        if not kinds_compatible(var_kind, member_value_kind(leaf)):
            continue
        is_arn = looks_like_arn(leaf)
        path = leaf["path"]
        lname = normalize_identifier(last_field(path))
        lstem = identifier_stem(last_field(path))
        shape_norm = normalize_identifier(leaf.get("shapeName", ""))
        shape_stem = identifier_stem(leaf.get("shapeName", ""))
        score = 0
        leftover = lname[len(vstem):] if len(vstem) >= 3 and lname.startswith(vstem) else ""
        if lname == vnorm:
            score = 100
        elif lstem == vstem and len(vstem) >= 3:
            score = 92
        elif shape_norm == vnorm or (shape_stem == vstem and len(vstem) >= 3):
            score = 88
        elif leftover and leftover in VARIABLE_SUFFIX_WORDS:
            score = 84
        elif len(vstem) >= 4 and vstem in shape_norm and (
            lname in GENERIC_MEMBER_NAMES or lname == tstem
        ):
            score = 78
        elif var_kind in ("name", "id") and lname in ("name", "names", "id", "ids") and vstem == tstem:
            score = 76
        if score == 0:
            continue
        if is_arn and not var_is_arn and score < 100:
            continue
        # Prefer shallower paths and shorter names when scores tie.
        depth = path.count(".")
        rank = (-score, depth, len(path), path)
        if best is None or rank < (-best[0], best[1], len(best[2]), best[2]):
            best = (score, depth, path, leaf)
    if best is None:
        return None, 0
    return best[3], best[0]


def arn_variables(arn_format: str) -> list[str]:
    return re.findall(r"\$\{([^}]+)\}", arn_format)


def dedupe_sorted(values) -> list:
    return sorted(set(values))


def build_operation_resources(namespace: str, operation_name: str, actions: list[str],
                              resources_by_ns: dict, actions_by_ns: dict,
                              primary_action: str | None, models: list[str],
                              botocore: Botocore, model_ops: dict) -> dict:
    # Resource types acted on by the primary action, resolved in the primary
    # action's namespace (which can differ from the operation namespace).
    resource_types: list[str] = []
    resource_namespace = namespace
    if primary_action and ":" in primary_action:
        ans, aname = primary_action.split(":", 1)
        resource_namespace = ans
        adef = actions_by_ns.get(ans, {}).get(aname)
        if adef:
            resource_types = sorted(set(adef.get("resources", [])))

    # API Gateway-style method actions list the union of all resource types
    # each method can act on. Narrow that union to resource types named by the
    # operation when the request model identifies one (for example
    # CreateRestApi -> RestApis) rather than attaching every union member.
    if primary_action and primary_action.split(":", 1)[1].upper() in HTTP_METHODS and len(resource_types) > 1:
        op_norm = normalize_identifier(operation_name)
        scored = []
        for rtype in resource_types:
            rn = normalize_identifier(rtype)
            singular = rn[:-1] if rn.endswith("s") and len(rn) > 3 else rn
            match_len = 0
            if singular and singular in op_norm:
                match_len = len(singular)
            elif rn and rn in op_norm:
                match_len = len(rn)
            if match_len:
                scored.append((match_len, rtype))
        if scored:
            best_len = max(length for length, _ in scored)
            resource_types = sorted({rtype for length, rtype in scored if length == best_len})

    # Find the botocore model operation shape.
    leaves: list[dict] = []
    for model_name in models:
        model = model_ops.get(model_name)
        if model and operation_name in model.get("operations", {}):
            leaves = operation_leaves(model, operation_name)
            break

    resources_entries = []
    matched_paths: set[str] = set()
    for rtype in resource_types:
        rdef = resources_by_ns.get(resource_namespace, {}).get(rtype, {})
        arn_formats = dedupe_sorted(rdef.get("arnFormats", []))
        fill: dict[str, str] = {}
        members: set[str] = set()
        for arn_format in arn_formats:
            for var in arn_variables(arn_format):
                if var in BUILTIN_ARN_VARS:
                    continue
                leaf, score = variable_candidates(var, rtype, leaves)
                if leaf and score > 0 and var not in fill:
                    fill[var] = leaf["path"]
                    members.add(leaf["path"])
                    matched_paths.add(leaf["path"])
        type_tokens = {
            normalize_identifier(part)
            for part in re.split(r"[^A-Za-z0-9]+", rtype)
            if len(normalize_identifier(part)) >= 3
        }
        if not type_tokens:
            type_tokens = {normalize_identifier(rtype)}
        for leaf in leaves:
            if looks_like_arn(leaf):
                field_norm = normalize_identifier(last_field(leaf["path"]))
                if not field_norm.endswith(("arn", "arns")):
                    continue
                if any(tok in field_norm for tok in type_tokens):
                    members.add(leaf["path"])
                    matched_paths.add(leaf["path"])
        entry: dict = {"type": rtype}
        if arn_formats:
            entry["arnFormats"] = arn_formats
        if fill:
            entry["fill"] = dict(sorted(fill.items()))
        if members:
            entry["members"] = sorted(members)
        resources_entries.append(entry)

    result: dict = {
        "action": primary_action or "",
        "actions": sorted(set(actions)),
        "resourceTypes": resource_types,
        "resources": resources_entries,
    }
    if matched_paths:
        locations = {}
        leaf_by_path = {leaf["path"]: leaf for leaf in leaves}
        for path in sorted(matched_paths):
            leaf = leaf_by_path.get(path)
            if not leaf:
                continue
            locations[path] = {
                "in": leaf.get("location") or "body",
                "name": leaf.get("locationName") or last_field(path),
            }
        result["locations"] = locations
    return result


def passed_role_kind(namespace: str, operation: str, leaf: dict) -> str | None:
    """Classify a request member as a passed role member, or return None."""
    if leaf.get("type") not in ("string", ""):
        return None
    if leaf.get("enum"):
        return None
    path = leaf["path"]
    name = last_field(path)
    if (namespace, operation, name) in EXCLUDED_ROLE_MEMBERS:
        return None
    norm_name = normalize_identifier(name)
    norm_path = normalize_identifier(path)
    doc = leaf.get("documentation", "").lower()
    if namespace == "ecs" and norm_name in ("taskdefinition", "taskdefinitionarn"):
        return "taskDefinition"
    if norm_name.endswith("instanceprofilearn") or (
        "iaminstanceprofile" in norm_path and norm_name in ("arn", "name")
    ):
        return "instanceProfile"
    if ROLE_MEMBER_RE.search(name):
        return "role"
    if "iam role" in doc and (norm_name.endswith(("arn", "name", "role")) or "role" in norm_name):
        return "role"
    return None


def passed_to_for_member(namespace: str, operation: str, member: str,
                         principals: list[str]) -> str | None:
    """Choose the iam:PassedToService principal for one request member."""
    if not principals:
        return None
    if len(principals) == 1:
        return principals[0]
    lname = normalize_identifier(last_field(member))
    path_norm = normalize_identifier(member)
    if namespace == "ecs":
        task_principal = next((p for p in principals if p.startswith("ecs-tasks.")), None)
        service_principal = next(
            (p for p in principals if p.startswith("ecs.") and not p.startswith("ecs-tasks.")),
            None,
        )
        if lname in ("taskdefinition", "taskdefinitionarn", "taskrolearn", "executionrolearn"):
            return task_principal or principals[0]
        if "overrides" in path_norm and ("taskrole" in lname or "executionrole" in lname):
            return task_principal or principals[0]
        return service_principal or principals[0]
    if namespace == "elasticmapreduce" and operation == "RunJobFlow":
        return EMR_RUN_JOB_FLOW_PRINCIPALS.get(last_field(member))
    # Prefer a principal whose service label appears in the member path.
    for principal in principals:
        label = normalize_identifier(principal.split(".", 1)[0])
        if label and label in path_norm:
            return principal
    # Otherwise prefer the operation namespace's own service principal.
    for principal in principals:
        label = principal.split(".", 1)[0].lower()
        if label == namespace:
            return principal
    for principal in principals:
        label = principal.split(".", 1)[0].lower()
        if namespace and namespace in label:
            return principal
    return principals[0]


def choose_primary_action(namespace: str, operation: str, action_names: list[str],
                          method: str | None = None) -> str | None:
    if not action_names:
        return None
    # Exact same full name wins.
    for a in action_names:
        if a == f"{namespace}:{operation}":
            return a
    # API Gateway and similar method-authorized operations: the route method
    # selects the action when the reference lists several method actions.
    if method:
        method_action = f"{namespace}:{method.upper()}"
        if method_action in action_names:
            return method_action
    # Prefer actions in the operation's own namespace.
    own = [a for a in action_names if a.startswith(namespace + ":")]
    candidates = own or list(action_names)
    if len(candidates) == 1:
        return candidates[0]
    op_low = operation.lower()
    op_head = re.match(r"[a-z]+", op_low).group(0) if op_low else ""

    def score(action: str):
        name = action.split(":", 1)[-1]
        name_low = name.lower()
        head = re.match(r"[a-z]+", name_low).group(0) if name_low else ""
        common = len(os.path.commonprefix([op_low, name_low]))
        return (1 if head and head == op_head else 0, common, -len(name), name)

    return sorted(candidates, key=score, reverse=True)[0]


def build_tables(botocore: Botocore, source_dir: Path | None, retrieved: str) -> dict[str, dict]:
    with INVENTORY_PATH.open(encoding="utf-8") as f:
        inventory = list(csv.DictReader(f))
    inventory_services = sorted({row["service"] for row in inventory})
    for service in inventory_services:
        if service not in WIRE_SERVICES:
            raise SystemExit(
                f"error: inventory service {service!r} has no wire-service mapping in {GENERATOR_NAME}; "
                "add it to WIRE_SERVICES"
            )
    namespaces = sorted({WIRE_SERVICES[s]["namespace"] for s in WIRE_SERVICES})

    # Source metadata repeated in each table for self-description.
    base_source = {
        "generator": GENERATOR_NAME,
        "serviceReference": SERVICE_REFERENCE_INDEX if source_dir is None else "saved-service-reference",
        "retrieved": retrieved,
        **botocore.provenance,
    }

    # ── Service Authorization Reference ─────────────────────────────────────
    service_refs: dict[str, dict] = {}
    for ns in namespaces:
        service_refs[ns] = load_service_reference(ns, source_dir)
    # Operations can be authorized by actions in other IAM namespaces (for
    # example glue:GetCatalogDiscovery -> aws-catalog:GetCatalogDiscovery).
    extra_namespaces = set()
    for ns in namespaces:
        for op in service_refs[ns].get("Operations", []) or []:
            for aa in op.get("AuthorizedActions", []) or []:
                svc = aa.get("Service")
                if svc and svc not in service_refs:
                    extra_namespaces.add(svc)
    for ns in sorted(extra_namespaces):
        service_refs[ns] = load_service_reference(ns, source_dir)
    loaded_namespaces = sorted(set(namespaces) | extra_namespaces)

    resources_by_ns: dict[str, dict] = {}
    actions_by_ns: dict[str, dict] = {}
    namespace_keys: dict[str, list[str]] = {}
    key_types: dict[str, list[str]] = defaultdict(set)
    action_keys: dict[str, list[str]] = {}
    resource_keys: dict[str, dict[str, list[str]]] = {}

    for ns in loaded_namespaces:
        ref = service_refs[ns]
        ns_resources = {}
        for r in ref.get("Resources", []) or []:
            name = r.get("Name")
            if not name:
                continue
            ns_resources[name] = {
                "arnFormats": dedupe_sorted(r.get("ARNFormats", []) or []),
                "conditionKeys": dedupe_sorted(r.get("ConditionKeys", []) or []),
            }
        resources_by_ns[ns] = ns_resources

        ns_actions = {}
        for a in ref.get("Actions", []) or []:
            name = a.get("Name")
            if not name:
                continue
            action_resources = []
            for rr in a.get("Resources", []) or []:
                rname = rr.get("Name") if isinstance(rr, dict) else rr
                if rname:
                    action_resources.append(rname)
            ckeys = dedupe_sorted(a.get("ActionConditionKeys", []) or [])
            ns_actions[name] = {
                "resources": dedupe_sorted(action_resources),
                "conditionKeys": ckeys,
            }
            if ckeys:
                action_keys[f"{ns}:{name}"] = ckeys
        actions_by_ns[ns] = ns_actions

        # Keys and types.
        for ck in ref.get("ConditionKeys", []) or []:
            kname = ck.get("Name")
            if not kname:
                continue
            key_types[kname].update(ck.get("Types", []) or [])
        nkeys = set()
        for ck in ref.get("ConditionKeys", []) or []:
            if ck.get("Name"):
                nkeys.add(ck["Name"])
        namespace_keys[ns] = sorted(nkeys)

        rkeys = {}
        for rname, rdef in ns_resources.items():
            if rdef["conditionKeys"]:
                rkeys[rname] = rdef["conditionKeys"]
        if rkeys:
            resource_keys[ns] = dict(sorted(rkeys.items()))

    # ── Botocore models ─────────────────────────────────────────────────────
    namespace_models: dict[str, list[str]] = {}
    for service in sorted(WIRE_SERVICES):
        info = WIRE_SERVICES[service]
        ns = info["namespace"]
        bucket = namespace_models.setdefault(ns, [])
        for model_name in info["models"]:
            if model_name not in bucket:
                bucket.append(model_name)
    for ns in namespace_models:
        namespace_models[ns].sort()

    model_ops: dict[str, dict] = {}
    model_meta: dict[str, dict] = {}
    for model_name in sorted({m for ms in namespace_models.values() for m in ms}):
        _, model = botocore.load(model_name)
        model_ops[model_name] = model
        model_meta[model_name] = model_metadata(model)

    # ── Service namespaces table ────────────────────────────────────────────
    local_index = read_source_file(source_dir, SOURCE_DIR_INDEX)
    if local_index is not None:
        index = json.loads(local_index)
        index_source = SOURCE_DIR_INDEX
    else:
        index = fetch_json(SERVICE_REFERENCE_INDEX)
        index_source = SERVICE_REFERENCE_INDEX
    all_namespaces = sorted({
        entry["service"]
        for entry in index
        if isinstance(entry, dict) and entry.get("service") and re.match(r"^[a-z0-9][a-z0-9-]{0,63}$", entry["service"])
    })
    service_namespaces_table = {
        "_source": {
            **base_source,
            "index": index_source,
            "note": "All IAM service namespaces published by the AWS Service Authorization Reference index.",
        },
        "serviceNamespaces": all_namespaces,
    }

    # ── Request resources table ─────────────────────────────────────────────
    # Build namespace -> operation -> authorized actions from Service Reference
    # (plus explicit adapter aliases/overrides and same-name action fallback).
    ns_operation_actions: dict[str, dict[str, list[str]]] = {}
    ns_operation_target: dict[str, dict[str, str]] = {}
    sar_operations: dict[str, set[str]] = {}
    for ns in namespaces:
        ref = service_refs[ns]
        ops: dict[str, list[str]] = {}
        all_ops: set[str] = set()
        for op in ref.get("Operations", []) or []:
            name = op.get("Name")
            if not name:
                continue
            all_ops.add(name)
            auths = []
            for aa in op.get("AuthorizedActions", []) or []:
                an = aa.get("Name")
                svc = aa.get("Service") or ns
                if an:
                    auths.append(f"{svc}:{an}")
            if not auths and name in actions_by_ns[ns]:
                auths = [f"{ns}:{name}"]
            if auths:
                ops[name] = sorted(set(auths))
        sar_operations[ns] = all_ops
        ns_operation_actions[ns] = ops
        ns_operation_target[ns] = {name: name for name in ops}

    # Aliases and overrides for adapter operation names.
    for full, target in OPERATION_ALIASES.items():
        ns, op = full.split(":", 1)
        if target in ns_operation_actions.get(ns, {}):
            ns_operation_actions[ns][op] = ns_operation_actions[ns][target]
            ns_operation_target[ns][op] = target
    for full, actions in ACTION_OVERRIDES.items():
        ns, op = full.split(":", 1)
        ns_operation_actions.setdefault(ns, {})[op] = sorted(set(actions))
        ns_operation_target.setdefault(ns, {})[op] = MEMBER_SHAPE_ALIASES.get(full, op)

    # Every inventory operation must either be mapped or in KNOWN_UNMAPPED.
    for row in inventory:
        service = row["service"]
        op_name = row["operation"]
        ns = WIRE_SERVICES[service]["namespace"]
        if op_name in ns_operation_actions.get(ns, {}):
            continue
        # Same-name action fallback (e.g. execute-api Invoke).
        if op_name in actions_by_ns.get(ns, {}):
            ns_operation_actions.setdefault(ns, {})[op_name] = [f"{ns}:{op_name}"]
            ns_operation_target.setdefault(ns, {})[op_name] = op_name
            continue
        full = f"{ns}:{op_name}"
        if full not in KNOWN_UNMAPPED:
            raise SystemExit(
                f"error: inventory operation {service}:{op_name} ({full}) is not mapped and is not in "
                f"KNOWN_UNMAPPED; add it to an alias/override or explicitly classify it"
            )

    mapped_op_keys: set[str] = set()
    request_operations: dict[str, dict] = {}
    ordered_ns_ops: list[tuple[str, str]] = []
    for ns in namespaces:
        for op in sorted(ns_operation_actions.get(ns, {})):
            ordered_ns_ops.append((ns, op))
    for ns, op in ordered_ns_ops:
        actions = ns_operation_actions[ns][op]
        if not actions:
            continue
        target_op = ns_operation_target.get(ns, {}).get(op, op)
        method = None
        for model_name in namespace_models.get(ns, []):
            model = model_ops.get(model_name)
            if model and target_op in model.get("operations", {}):
                method = model["operations"][target_op].get("http", {}).get("method")
                if method:
                    break
        primary = choose_primary_action(ns, op, actions, method)
        entry = build_operation_resources(
            ns, target_op, actions, resources_by_ns, actions_by_ns,
            primary, namespace_models.get(ns, []), botocore, model_ops,
        )
        request_operations[f"{ns}:{op}"] = entry
        mapped_op_keys.add(f"{ns}:{op}")

    # Known-unmapped: explicit adapter operations plus every SAR operation that
    # publishes no authorized action and has no same-name action.
    known_unmapped = dict(KNOWN_UNMAPPED)
    for ns in namespaces:
        for op_name in sorted(sar_operations.get(ns, set())):
            if op_name in ns_operation_actions.get(ns, {}):
                continue
            key = f"{ns}:{op_name}"
            known_unmapped.setdefault(
                key,
                "AWS Service Authorization Reference publishes no AuthorizedActions and no same-name action "
                "for this operation",
            )

    missing_inventory: set[str] = set()
    for row in inventory:
        service = row["service"]
        op_name = row["operation"]
        ns = WIRE_SERVICES[service]["namespace"]
        if f"{ns}:{op_name}" not in request_operations:
            missing_inventory.add(f"{ns}:{op_name}")
    unexpected = sorted(missing_inventory - set(known_unmapped))
    if unexpected:
        raise SystemExit(
            "error: inventory operations are neither mapped nor explicitly known-unmapped: "
            + ", ".join(unexpected)
        )
    stale = sorted(set(known_unmapped) & set(request_operations))
    if stale:
        raise SystemExit(
            "error: known-unmapped operations are now mapped; remove them from KNOWN_UNMAPPED: "
            + ", ".join(stale)
        )

    services_meta = {}
    for service in sorted(WIRE_SERVICES):
        info = WIRE_SERVICES[service]
        services_meta[service] = {
            "namespace": info["namespace"],
            "models": sorted(info["models"]),
        }

    resources_table_ns = {}
    for ns in loaded_namespaces:
        resources_table_ns[ns] = {
            rname: {
                "arnFormats": rdef["arnFormats"],
                "conditionKeys": rdef["conditionKeys"],
            }
            for rname, rdef in sorted(resources_by_ns.get(ns, {}).items())
        }

    request_resources_table = {
        "_source": {
            **base_source,
            "note": (
                "operation -> primary/all authorized IAM actions, resource types, ARN formats, "
                "request member paths and locations. Member paths use [] for list elements and .* "
                "for map values. fill maps ARN template variables to request member paths. "
                "Operations with no resource types authorize on '*'."
            ),
            "aliases": dict(sorted(OPERATION_ALIASES.items())),
            "actionOverrides": {k: sorted(v) for k, v in sorted(ACTION_OVERRIDES.items())},
        },
        "services": services_meta,
        "resources": resources_table_ns,
        "operations": dict(sorted(request_operations.items())),
    }

    # ── Authorized/companion actions table ──────────────────────────────────
    operation_actions = {
        key: sorted(set(entry["actions"]))
        for key, entry in sorted(request_operations.items())
    }
    authorized_actions: dict[str, dict[str, str]] = {}
    companions: dict[str, list[dict]] = {}
    for key, entry in sorted(request_operations.items()):
        ns, op = key.split(":", 1)
        actions = entry["actions"]
        primary = entry["action"]
        if len(actions) == 1 and actions[0] != key:
            authorized_actions.setdefault(ns, {})[op] = actions[0]
        extras = [a for a in actions if a != primary and a != "iam:PassRole"]
        extras = [a for a in extras if not a.startswith("aws-portal:")]
        if extras:
            # Find request members whose names resemble the companion action.
            target_op = ns_operation_target.get(ns, {}).get(op, op)
            leaves = []
            for model_name in namespace_models.get(ns, []):
                model = model_ops.get(model_name)
                if model and target_op in model.get("operations", {}):
                    leaves = operation_leaves(model, target_op)
                    break
            comp_entries = []
            for action in sorted(set(extras)):
                cname = action.split(":", 1)[-1]
                words = [
                    normalize_identifier(w)
                    for w in re.findall(r"[A-Z][a-z0-9]*|[a-z0-9]+", cname)
                ]
                words = [w for w in words if len(w) >= 4 and w not in ("get", "set", "list", "tag", "session")]
                member_paths = set()
                for leaf in leaves:
                    lname = identifier_stem(leaf["name"])
                    if any(w and (lname == w or lname.startswith(w) or w.startswith(lname) and len(lname) >= 4) for w in words):
                        member_paths.add(leaf["path"])
                centry: dict = {
                    "action": action,
                    "conditional": True,
                    "source": "aws-service-reference",
                }
                if member_paths:
                    centry["members"] = sorted(member_paths)
                comp_entries.append(centry)
            if comp_entries:
                companions[key] = comp_entries
    for ns in sorted(authorized_actions):
        authorized_actions[ns] = dict(sorted(authorized_actions[ns].items()))
    actions_without_resource_types = {}
    for ns in namespaces:
        names = sorted(
            name for name, adef in actions_by_ns.get(ns, {}).items()
            if not adef.get("resources")
        )
        if names:
            actions_without_resource_types[ns] = names
    authorized_actions_table = {
        "_source": {
            **base_source,
            "note": (
                "operationActions is the verbatim AWS Service Authorization Reference "
                "AuthorizedActions list for each operation. authorizedActions maps operations "
                "authorized under a single differently named action. companions lists additional "
                "authorized actions beyond the primary action (conditionally required; "
                "iam:PassRole is in iam-passed-roles.json). Advanced request-conditional tables "
                "(per-entry, preconditions, conditionallyRequired) are deferred; returnedOnlyIf "
                "response fields are in iam-returned-only-if.json. See the package README."
            ),
        },
        "operationActions": operation_actions,
        "authorizedActions": dict(sorted(authorized_actions.items())),
        "companions": dict(sorted(companions.items())),
        "actionsWithoutResourceTypes": dict(sorted(actions_without_resource_types.items())),
    }

    # ── Returned-only response field metadata ───────────────────────────────
    returned_operations: dict[str, list[dict]] = {}
    for key, entry in sorted(request_operations.items()):
        ns, op = key.split(":", 1)
        target_op = ns_operation_target.get(ns, {}).get(op, op)
        leaves: list[dict] = []
        model_name_used = ""
        for model_name in namespace_models.get(ns, []):
            model = model_ops.get(model_name)
            if model and target_op in model.get("operations", {}):
                leaves = operation_output_leaves(model, target_op)
                model_name_used = model_name
                break
        if not leaves:
            continue
        fields_by_key: dict[tuple, dict] = {}
        excluded = RETURNED_ONLY_IF_EXCLUDED.get(key, set())
        for field in derive_returned_only_fields(
            entry["actions"], entry["action"], leaves, model_name_used, target_op
        ):
            if field["path"] in excluded:
                continue
            fkey = (field["path"], field["in"], field["wireName"], field["action"])
            fields_by_key[fkey] = field
        if fields_by_key:
            returned_operations[key] = list(fields_by_key.values())

    for key, overrides in sorted(RETURNED_ONLY_IF_OVERRIDES.items()):
        if key not in request_operations:
            raise SystemExit(
                f"error: returnedOnlyIf override {key} is not a mapped operation in {GENERATOR_NAME}"
            )
        ns, _ = key.split(":", 1)
        ns_actions = actions_by_ns.get(ns, {})
        fields_by_key = {
            (f["path"], f["in"], f["wireName"], f["action"]): f
            for f in returned_operations.get(key, [])
        }
        target_op = ns_operation_target.get(ns, {}).get(key.split(":", 1)[1], key.split(":", 1)[1])
        output_leaves: list[dict] = []
        leaf_model = ""
        for model_name in namespace_models.get(ns, []):
            model = model_ops.get(model_name)
            if model and target_op in model.get("operations", {}):
                output_leaves = operation_output_leaves(model, target_op)
                leaf_model = model_name
                break
        excluded = RETURNED_ONLY_IF_EXCLUDED.get(key, set())
        for raw in overrides:
            field = dict(raw)
            if field.get("path") in excluded:
                raise SystemExit(
                    f"error: returnedOnlyIf override {key} field {field.get('path')} is excluded"
                )
            for required in ("path", "in", "wireName", "action", "source", "evidence"):
                if not str(field.get(required, "")).strip():
                    raise SystemExit(
                        f"error: returnedOnlyIf override {key} field missing {required}: {raw}"
                    )
            field_errors = validate_returned_only_field(field, f"returnedOnlyIf override {key}")
            if field_errors:
                raise SystemExit("error: " + "; ".join(field_errors))
            action_ns, action_name = field["action"].split(":", 1)
            if action_ns != ns or action_name not in ns_actions:
                raise SystemExit(
                    f"error: returnedOnlyIf override {key} action {field['action']} is not a published "
                    f"{ns} action in the AWS Service Authorization Reference"
                )
            # Override paths/wire names are checked against the pinned botocore
            # output shape when that member exists in the model. Provider/wire
            # fields absent from botocore are allowed only for service-specific
            # entries, which must carry their own evidence.
            matching_leaves = [
                leaf for leaf in output_leaves
                if leaf.get("path") == field["path"]
                or normalize_response_field_path(leaf.get("path", "")) == field["path"]
            ]
            if matching_leaves:
                leaf = matching_leaves[0]
                leaf_in = "header" if leaf.get("location") == "header" else "body"
                expected_wire = response_field_wire_name(leaf, leaf.get("path", ""))
                if field["in"] != leaf_in:
                    raise SystemExit(
                        f"error: returnedOnlyIf override {key} field {field['path']} in={field['in']!r} "
                        f"does not match botocore {leaf_model} location {leaf_in!r}"
                    )
                if field["wireName"] != expected_wire:
                    raise SystemExit(
                        f"error: returnedOnlyIf override {key} field {field['path']} wireName="
                        f"{field['wireName']!r} does not match botocore {leaf_model} wire name {expected_wire!r}"
                    )
            elif field["source"] != "service-specific":
                raise SystemExit(
                    f"error: returnedOnlyIf override {key} field {field['path']} is not present in the "
                    f"pinned botocore {leaf_model or ns} output shape"
                )
            fkey = (field["path"], field["in"], field["wireName"], field["action"])
            fields_by_key[fkey] = field
        returned_operations[key] = list(fields_by_key.values())

    for key, fields in returned_operations.items():
        returned_operations[key] = sorted(fields, key=returned_only_field_sort_key)

    returned_only_table = {
        "_source": {
            **base_source,
            "note": (
                "Response members and headers returned only when the caller is allowed "
                "the listed IAM action (returnedOnlyIf). Automatic entries come from the "
                "AWS Service Authorization Reference AuthorizedActions list combined with "
                "botocore response member documentation; explicit service-specific entries "
                "carry their source/evidence. Field paths use dot nesting, [] for list "
                "elements and * map-value wildcard segments (Map.* / Map.*.Field); collection "
                "fields carry resourcePath for per-item resource authorization; header entries "
                "name the wire header in wireName. Per-service "
                "provider enforcement is tracked separately in docs/aws/iam-enforcement.md."
            ),
        },
        "operations": {
            key: {"fields": fields}
            for key, fields in sorted(returned_operations.items())
            if fields
        },
    }

    # ── Service condition keys table ────────────────────────────────────────
    all_key_names = set(key_types)
    for ckeys in action_keys.values():
        all_key_names.update(ckeys)
    for ns_map in resource_keys.values():
        for ckeys in ns_map.values():
            all_key_names.update(ckeys)
    for ns in namespace_keys:
        all_key_names.update(namespace_keys[ns])
    condition_types = {k: sorted(key_types.get(k, set())) for k in sorted(all_key_names)}
    condition_keys_table = {
        "_source": {
            **base_source,
            "note": (
                "Service Authorization Reference condition keys: per-namespace definitions, "
                "action condition keys and resource-type condition keys."
            ),
        },
        "types": condition_types,
        "namespaceKeys": dict(sorted(namespace_keys.items())),
        "actionKeys": dict(sorted(action_keys.items())),
        "resourceKeys": dict(sorted(resource_keys.items())),
    }

    # ── Global condition keys table (AWS IAM User Guide page) ───────────────
    local_global = read_source_file(source_dir, SOURCE_DIR_GLOBAL_KEYS)
    if local_global is not None:
        page = local_global
        page_source = SOURCE_DIR_GLOBAL_KEYS
    else:
        page = fetch_bytes(GLOBAL_KEYS_PAGE, timeout=60).decode("utf-8")
        page_source = GLOBAL_KEYS_PAGE
    global_keys = parse_global_condition_keys(page)
    global_condition_keys_table = {
        "_source": {
            **base_source,
            "page": page_source,
            "note": (
                "Global condition keys from the AWS IAM User Guide. Trailing '/tag-key' "
                "placeholders are normalized to '/${TagKey}' to match AWS Service "
                "Authorization Reference key names."
            ),
        },
        "keys": dict(sorted(global_keys.items())),
    }

    # ── Request condition keys table ────────────────────────────────────────
    action_to_ops: dict[str, list[str]] = defaultdict(list)
    for ns in namespaces:
        for op_name, actions in ns_operation_actions.get(ns, {}).items():
            for action in actions:
                if not action.startswith(ns + ":"):
                    continue
                action_to_ops[action].append(op_name)
    # Ensure each action that shares its name with an operation is findable.
    for ns in namespaces:
        for aname in actions_by_ns.get(ns, {}):
            action = f"{ns}:{aname}"
            if action not in action_to_ops and aname in ns_operation_actions.get(ns, {}):
                action_to_ops[action].append(aname)

    request_actions: dict[str, list[str]] = {}
    request_members: dict[str, dict[str, list[str]]] = {}
    request_protocols: dict[str, str] = {}
    request_key_types: dict[str, list[str]] = {}
    for ns in namespaces:
        protocol = ""
        for model_name in namespace_models.get(ns, []):
            model = model_ops.get(model_name)
            if model:
                protocol = model_protocol(model)
                break
        for aname, adef in sorted(actions_by_ns.get(ns, {}).items()):
            action = f"{ns}:{aname}"
            keys = adef.get("conditionKeys", [])
            if not keys:
                continue
            op_names = sorted(set(action_to_ops.get(action, [])))
            if not op_names:
                continue
            # Gather leaves from the model operations that authorize this action.
            all_leaves: list[dict] = []
            used_protocol = protocol
            found_model = False
            for op_name in op_names:
                target_op = ns_operation_target.get(ns, {}).get(op_name, op_name)
                for model_name in namespace_models.get(ns, []):
                    model = model_ops.get(model_name)
                    if model and target_op in model.get("operations", {}):
                        all_leaves.extend(operation_leaves(model, target_op))
                        used_protocol = model_protocol(model) or used_protocol
                        found_model = True
                        break
            if not found_model:
                continue
            matched: dict[str, list[str]] = {}
            for key in keys:
                if ":" not in key:
                    continue
                local = key.split(":", 1)[1]
                if "${" in local or "/" in local or "<" in local:
                    continue
                lnorm = normalize_identifier(local)
                if len(lnorm) < 2:
                    continue
                paths = set()
                for leaf in all_leaves:
                    if leaf.get("type") not in ("string", "boolean", "integer", "long", ""):
                        continue
                    fname = normalize_identifier(leaf["name"])
                    if fname == lnorm:
                        paths.add(leaf["path"])
                if paths:
                    matched[key] = sorted(paths)
                    request_key_types[key] = condition_types.get(key, [])
            if matched:
                request_actions[action] = sorted(matched)
                request_members[action] = dict(sorted(matched.items()))
                if used_protocol:
                    request_protocols[action] = used_protocol
    request_condition_keys_table = {
        "_source": {
            **base_source,
            "note": (
                "Service condition keys whose value is read from a request member, matched by "
                "member name against the botocore request shape. Service-documentation-specific "
                "formats (aliases, formatted values, maps and ARNs given by name) are deferred; "
                "see the package README."
            ),
        },
        "keyTypes": dict(sorted(request_key_types.items())),
        "actions": dict(sorted(request_actions.items())),
        "members": dict(sorted(request_members.items())),
        "protocols": dict(sorted(request_protocols.items())),
    }

    # ── Passed roles table ──────────────────────────────────────────────────
    passed_operations: dict[str, dict] = {}
    passed_not_read: dict[str, str] = {}
    for ns in namespaces:
        ref = service_refs[ns]
        for op in ref.get("Operations", []) or []:
            op_name = op.get("Name")
            if not op_name:
                continue
            pass_role_entry = None
            for aa in op.get("AuthorizedActions", []) or []:
                if aa.get("Service") == "iam" and aa.get("Name") == "PassRole":
                    pass_role_entry = aa
                    break
            if pass_role_entry is None:
                continue
            key = f"{ns}:{op_name}"
            context = pass_role_entry.get("Context") or {}
            principals = sorted({
                str(p) for p in (context.get("iam:PassedToService") or []) if str(p).strip()
            })
            if not principals:
                passed_not_read[key] = (
                    "Service Authorization Reference does not specify iam:PassedToService for this operation"
                )
                continue
            target_op = ns_operation_target.get(ns, {}).get(op_name, op_name)
            leaves: list[dict] = []
            found = False
            for model_name in namespace_models.get(ns, []):
                model = model_ops.get(model_name)
                if model and target_op in model.get("operations", {}):
                    leaves = operation_leaves(model, target_op)
                    found = True
                    break
            if not found:
                passed_not_read[key] = "no botocore model for operation"
                continue
            roles = []
            seen_members: set[str] = set()
            for leaf in leaves:
                kind = passed_role_kind(ns, op_name, leaf)
                if kind is None:
                    continue
                member = leaf["path"]
                if member in seen_members:
                    continue
                passed_to = passed_to_for_member(ns, op_name, member, principals)
                if passed_to is None:
                    continue
                entry = {"member": member, "passedTo": passed_to}
                if kind == "instanceProfile":
                    entry["instanceProfile"] = True
                elif kind == "taskDefinition":
                    entry["taskDefinition"] = True
                seen_members.add(member)
                roles.append(entry)
            if not roles:
                passed_not_read[key] = "request has no member naming an IAM role for the operation's passed-to services"
                continue
            roles.sort(key=lambda r: r["member"])
            passed_operations[key] = {
                "passedTo": principals,
                "roles": roles,
            }
    passed_roles_table = {
        "_source": {
            **base_source,
            "note": (
                "Operations listing iam:PassRole in the Service Authorization Reference. passedTo "
                "holds the operation's full iam:PassedToService service principals. roles lists "
                "request members naming role/role ARN/instance-profile inputs or ECS task "
                "definitions (taskDefinition=true), with each member mapped to one of the "
                "operation's passed-to principals."
            ),
        },
        "operations": dict(sorted(passed_operations.items())),
        "notRead": dict(sorted(passed_not_read.items())),
    }

    # ── No-auth operations table ────────────────────────────────────────────
    no_auth_targets: dict[str, set[str]] = defaultdict(set)
    no_auth_query: set[str] = set()
    no_auth_rest: dict[str, set[str]] = defaultdict(set)
    for model_name in botocore.model_names():
        try:
            _, model = botocore.load(model_name)
        except Exception:
            continue
        meta = model_metadata(model)
        protocol = model_protocol(model)
        target_prefix = meta.get("targetPrefix")
        endpoint_prefix = meta.get("endpointPrefix") or meta.get("signingName") or model_name
        for op_name, op in model.get("operations", {}).items():
            auths = op.get("auth") or []
            unsigned = op.get("authtype") == "none" or "smithy.api#noAuth" in auths
            if not unsigned:
                continue
            if target_prefix:
                no_auth_targets[target_prefix].add(op_name)
            elif protocol in ("query", "ec2"):
                no_auth_query.add(op_name)
            else:
                no_auth_rest[str(endpoint_prefix)].add(op_name)
    no_auth_table = {
        "_source": {
            **base_source,
            "note": (
                "Operations botocore marks as unsigned (authtype none / noAuth), grouped by "
                "target prefix, Query protocol and REST endpoint prefix. permissionless lists "
                "operations that still need credentials but require no IAM permission grant."
            ),
        },
        "targets": {k: sorted(v) for k, v in sorted(no_auth_targets.items())},
        "query": sorted(no_auth_query),
        "rest": {k: sorted(v) for k, v in sorted(no_auth_rest.items())},
        "permissionless": sorted(PERMISSIONLESS_OPERATIONS),
    }

    # ── REST routes table ───────────────────────────────────────────────────
    rest_models: dict[str, dict] = {}
    rest_services: dict[str, set[str]] = {}
    for service in sorted(WIRE_SERVICES):
        info = WIRE_SERVICES[service]
        for model_name in info["models"]:
            model = model_ops.get(model_name)
            if not model:
                continue
            if not model_protocol(model).startswith("rest-"):
                continue
            rest_services.setdefault(service, set()).add(model_name)
            if model_name in rest_models:
                continue
            meta = model_metadata(model)
            operations = {}
            shapes = model.get("shapes", {})
            for op_name in sorted(model.get("operations", {})):
                op = model["operations"][op_name]
                http = op.get("http", {})
                method = http.get("method")
                uri = http.get("requestUri")
                if not method or not uri:
                    continue
                entry: dict = {"method": method, "requestUri": uri}
                input_ref = op.get("input")
                if isinstance(input_ref, dict) and input_ref.get("shape"):
                    shape = shapes.get(input_ref["shape"], {})
                    query_req = set()
                    header_req = set()
                    for req_name in shape.get("required", []) or []:
                        mem = shape.get("members", {}).get(req_name, {})
                        loc = mem.get("location")
                        lname = mem.get("locationName") or req_name
                        if loc == "querystring":
                            query_req.add(lname)
                        elif loc == "header":
                            header_req.add(lname)
                    requires = {}
                    if query_req:
                        requires["query"] = sorted(query_req)
                    if header_req:
                        requires["headers"] = sorted(header_req)
                    if requires:
                        entry["requires"] = requires
                operations[op_name] = entry
            # Keep query/header requirements only where they distinguish two
            # or more operations sharing the same method and URI template.
            shared_counts = defaultdict(int)
            for op_name, entry in operations.items():
                shared_counts[(entry["method"], entry["requestUri"])] += 1
            for entry in operations.values():
                if "requires" in entry and shared_counts[(entry["method"], entry["requestUri"])] == 1:
                    del entry["requires"]
            rest_models[model_name] = {
                "credentialScope": model_credential_scope(model),
                "apiVersion": meta.get("apiVersion", ""),
                "protocol": model_protocol(model),
                "operations": operations,
            }
    rest_aliases = {}
    for full, target in sorted(OPERATION_ALIASES.items()):
        ns, _ = full.split(":", 1)
        found = False
        for info in WIRE_SERVICES.values():
            if info["namespace"] != ns:
                continue
            for model_name in info["models"]:
                model = model_ops.get(model_name)
                if model and model_name in rest_models and target in model.get("operations", {}):
                    found = True
                    break
            if found:
                break
        if found:
            rest_aliases[full] = target
    rest_routes_table = {
        "_source": {
            **base_source,
            "note": (
                "REST route metadata from botocore models for REST services in the inventory: "
                "multiple models per wire service, operation aliases for adapter operation names, "
                "HTTP method, request URI template (including literal query discriminators) and "
                "required query/header parameters."
            ),
        },
        "aliases": dict(sorted(rest_aliases.items())),
        "services": {k: sorted(v) for k, v in sorted(rest_services.items())},
        "models": dict(sorted(rest_models.items())),
    }

    # ── Known-unmapped table ────────────────────────────────────────────────
    known_unmapped_table = {
        "_source": {
            **base_source,
            "note": (
                "Operations deliberately left unmapped to an IAM action: inventory operations with no "
                "published AWS IAM action and Service Authorization Reference operations that publish "
                "no AuthorizedActions or same-name action. Coverage tests require every inventory "
                "operation to be mapped or listed here."
            ),
        },
        "operations": dict(sorted(known_unmapped.items())),
    }

    return {
        "iam-authorized-actions.json": authorized_actions_table,
        "iam-condition-keys.json": condition_keys_table,
        "iam-global-condition-keys.json": global_condition_keys_table,
        "iam-no-auth-operations.json": no_auth_table,
        "iam-passed-roles.json": passed_roles_table,
        "iam-request-resources.json": request_resources_table,
        "iam-returned-only-if.json": returned_only_table,
        "iam-service-namespaces.json": service_namespaces_table,
        "known-unmapped.json": known_unmapped_table,
        "request-condition-keys.json": request_condition_keys_table,
        "rest-routes.json": rest_routes_table,
    }


SECTION_RE = re.compile(r'<h2\b[^>]*id="condition-keys-[^"]*"[^>]*>(.*?)</h2>', re.S)
ENTRY_RE = re.compile(r'<h3\b[^>]*id="condition-keys-[^"]*"[^>]*>(.*?)</h3>', re.S)
FIELD_RE = re.compile(
    r"<p>\s*<b>(?:<a[^>]*>)?(Availability|Data type|Value type)(?:</a>)?</b>\s*(?:&ndash;|–|-)\s*(.*?)</p>",
    re.S,
)


def html_text(fragment: str) -> str:
    inline = re.sub(r"</?(?:a|b|code|em|i|span|strong|awsui-icon)\b[^>]*>", "", fragment)
    plain = re.sub(r"<[^>]+>", " ", inline)
    return re.sub(r"\s+", " ", html.unescape(plain)).strip()


def derive_global_key_flags(availability: str) -> dict:
    """Derive always/anonymous flags from an availability sentence."""
    flags: dict = {}
    low = re.sub(r"\s+", " ", availability).strip().lower().replace("\u2019", "'")
    sentences = [s.strip(" .") for s in re.split(r"(?<=[.!?])\s+", low) if s.strip()]
    qualifiers = (
        "not always included",
        "for most service actions",
        "for iam users",
        "following actions",
        "don't support",
        "do not support",
        "does not support",
        "except when",
        "only when",
        "only if",
        "not present",
        "do not include",
        "does not include",
        "exclude",
        "except ",
    )
    if any(sentence == "this key is always included in the request context" for sentence in sentences):
        if not any(q in low for q in qualifiers):
            flags["always"] = True
    if "anonymous request" in low or "anonymous caller" in low:
        if re.search(r"anonymous requests?\b.*?\bdo not include this key", low) or re.search(
            r"anonymous requests?\b.*?\bnot include this key", low
        ):
            flags["anonymous"] = False
        elif "including anonymous requests" in low:
            flags["anonymous"] = True
    return flags


def parse_global_condition_keys(page: str) -> dict[str, dict]:
    sections = list(SECTION_RE.finditer(page))
    keys: dict[str, dict] = {}
    for idx, section in enumerate(sections):
        section_name = html_text(section.group(1))
        start = section.end()
        end = sections[idx + 1].start() if idx + 1 < len(sections) else len(page)
        body = page[start:end]
        entries = list(ENTRY_RE.finditer(body))
        for j, entry in enumerate(entries):
            key_name = html_text(entry.group(1))
            if not key_name:
                continue
            entry_end = entries[j + 1].start() if j + 1 < len(entries) else len(body)
            entry_body = body[entry.end():entry_end]
            fields = {}
            for label, value in FIELD_RE.findall(entry_body):
                fields[label] = html_text(value)
            if key_name.endswith("/tag-key"):
                key_name = key_name[: -len("/tag-key")] + "/${TagKey}"
            item: dict = {"section": section_name}
            if "Data type" in fields:
                item["type"] = fields["Data type"]
            if "Value type" in fields:
                item["valueType"] = fields["Value type"]
            if "Availability" in fields:
                item["availability"] = fields["Availability"]
                item.update(derive_global_key_flags(fields["Availability"]))
            keys[key_name] = item
    if len(keys) < MIN_GLOBAL_KEYS:
        raise ValueError(
            f"parsed only {len(keys)} global condition keys from {GLOBAL_KEYS_PAGE} (expected at least {MIN_GLOBAL_KEYS})"
        )
    missing_required = sorted(REQUIRED_GLOBAL_KEYS - set(keys))
    if missing_required:
        raise ValueError(f"global condition key page is missing required keys: {', '.join(missing_required)}")
    return keys


def render_json(document: dict) -> str:
    return json.dumps(document, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def checksum_document(files: dict[str, str], retrieved: str) -> dict:
    return {
        "_source": {
            "generator": GENERATOR_NAME,
            "algorithm": "sha256",
            "retrieved": retrieved,
            "note": "SHA-256 checksums of every embedded AWS IAM data table.",
        },
        "algorithm": "sha256",
        "files": dict(sorted(files.items())),
    }


def write_tables(tables: dict[str, dict], output_dir: Path = OUTPUT_DIR,
                 validate: bool = True) -> None:
    rendered: dict[str, bytes] = {}
    for name in TABLE_FILES:
        if name not in tables:
            raise ValueError(f"missing generated table {name}")
        rendered[name] = render_json(tables[name]).encode("utf-8")
    files_checksums = {name: hashlib.sha256(data).hexdigest() for name, data in rendered.items()}
    retrieved = tables["iam-service-namespaces.json"]["_source"]["retrieved"]
    checksums_bytes = render_json(checksum_document(files_checksums, retrieved)).encode("utf-8")
    output_dir.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=output_dir.name + ".stage-", dir=output_dir.parent))
    try:
        for name, data in rendered.items():
            (stage / name).write_bytes(data)
        (stage / CHECKSUM_FILE).write_bytes(checksums_bytes)
        if validate:
            errors = validate_offline(stage)
            if errors:
                raise ValueError("generated tables failed validation: " + "; ".join(errors))
        # Publish only validated files; checksum manifest is replaced last.
        for name in TABLE_FILES:
            os.replace(stage / name, output_dir / name)
        os.replace(stage / CHECKSUM_FILE, output_dir / CHECKSUM_FILE)
    finally:
        shutil.rmtree(stage, ignore_errors=True)
    for name in TABLE_FILES:
        print(f"wrote {output_dir / name} ({len(rendered[name])} bytes)")


def load_json_checked(path: Path) -> dict:
    """Read JSON rejecting duplicate and out-of-order object keys."""
    def hook(pairs):
        keys = [k for k, _ in pairs]
        if keys != sorted(keys):
            raise ValueError(f"{path.name}: object keys are not sorted: {keys[:5]}")
        if len(keys) != len(set(keys)):
            raise ValueError(f"{path.name}: duplicate object keys")
        return dict(pairs)

    raw = path.read_text(encoding="utf-8")
    return json.loads(raw, object_pairs_hook=hook)


def assert_sorted_unique(name: str, values, context: str) -> None:
    if not isinstance(values, list):
        raise ValueError(f"{context}: expected a list")
    if any(not isinstance(v, str) for v in values):
        raise ValueError(f"{context}: expected string entries")
    if values != sorted(values):
        raise ValueError(f"{context}: list is not sorted")
    if len(values) != len(set(values)):
        raise ValueError(f"{context}: list contains duplicates")


def validate_offline(output_dir: Path = OUTPUT_DIR) -> list[str]:
    """Validate tables and checksums without network access."""
    errors: list[str] = []
    try:
        checksums = load_json_checked(output_dir / CHECKSUM_FILE)
    except Exception as e:
        return [f"could not read {CHECKSUM_FILE}: {e}"]
    if checksums.get("algorithm") != "sha256":
        errors.append("checksums.json: algorithm must be sha256")
    files = checksums.get("files", {})
    if not isinstance(files, dict):
        return ["checksums.json: files must be an object"]
    present = sorted(p.name for p in output_dir.glob("*.json") if p.name != CHECKSUM_FILE)
    if sorted(files) != present:
        errors.append(
            f"checksums.json: file list mismatch (checksums={sorted(files)}, present={present})"
        )
    if sorted(files) != sorted(TABLE_FILES):
        errors.append(
            f"checksums.json: expected tables {sorted(TABLE_FILES)}, got {sorted(files)}"
        )
    docs = {}
    for name in TABLE_FILES:
        path = output_dir / name
        if not path.exists():
            errors.append(f"missing table {name}")
            continue
        raw = path.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        if files.get(name) != digest:
            errors.append(f"{name}: checksum mismatch (expected {files.get(name)}, got {digest})")
        try:
            docs[name] = load_json_checked(path)
        except Exception as e:
            errors.append(f"{name}: {e}")
    if errors:
        return errors

    # Shape and ordering checks.
    try:
        for name, doc in docs.items():
            src = doc.get("_source")
            if not isinstance(src, dict) or src.get("generator") != GENERATOR_NAME:
                errors.append(f"{name}: missing or invalid _source.generator")
                continue
            for field in ("index", "page", "serviceReference"):
                value = src.get(field)
                if isinstance(value, str) and (
                    value.startswith("/") or re.match(r"^[A-Za-z]:[\\/]", value)
                ):
                    errors.append(f"{name}: _source.{field} must be a logical/relative path, not {value!r}")
        cs_src = checksums.get("_source")
        if not isinstance(cs_src, dict) or cs_src.get("generator") != GENERATOR_NAME:
            errors.append("checksums.json: missing or invalid _source.generator")

        # Coverage can be checked from the checked-in tables and inventory alone.
        req = docs["iam-request-resources.json"]
        services = req.get("services", {})
        operations = req.get("operations", {})
        resource_defs = req.get("resources", {})
        for service, info in services.items():
            if not isinstance(info, dict) or not info.get("namespace"):
                errors.append(f"iam-request-resources.json: invalid service entry {service}")
                continue
            if "models" in info:
                assert_sorted_unique(service, info["models"], f"services.{service}.models")
            if info["namespace"] not in resource_defs:
                errors.append(f"iam-request-resources.json: service {service} namespace has no resources entry")
        for key, entry in operations.items():
            if ":" not in key:
                errors.append(f"iam-request-resources.json: invalid operation key {key}")
                continue
            if not isinstance(entry.get("actions"), list) or not entry["actions"]:
                errors.append(f"iam-request-resources.json: {key} has no actions")
            else:
                assert_sorted_unique(key, entry["actions"], f"operations.{key}.actions")
            if not entry.get("action") or entry["action"] not in entry.get("actions", []):
                errors.append(f"iam-request-resources.json: {key} primary action missing or not in actions")
            if not isinstance(entry.get("resourceTypes"), list):
                errors.append(f"iam-request-resources.json: {key} resourceTypes missing")
            else:
                assert_sorted_unique(key, entry["resourceTypes"], f"operations.{key}.resourceTypes")
            for res in entry.get("resources", []):
                if not res.get("type"):
                    errors.append(f"iam-request-resources.json: {key} resource entry missing type")
                elif entry.get("resourceTypes") and res["type"] not in entry["resourceTypes"]:
                    errors.append(f"iam-request-resources.json: {key} resource {res['type']} not in resourceTypes")
                for field in ("arnFormats", "members"):
                    if field in res:
                        assert_sorted_unique(key, res[field], f"operations.{key}.resources.{field}")
                for variable, member in (res.get("fill") or {}).items():
                    if not variable or not member:
                        errors.append(f"iam-request-resources.json: {key} empty fill entry")

        known = docs["known-unmapped.json"].get("operations", {})
        for key, reason in known.items():
            if ":" not in key:
                errors.append(f"known-unmapped.json: invalid operation key {key}")
            if not isinstance(reason, str) or not reason:
                errors.append(f"known-unmapped.json: {key} has no reason")
            if key in operations:
                errors.append(f"known-unmapped.json: {key} is now mapped")
        with INVENTORY_PATH.open(encoding="utf-8") as f:
            inventory = list(csv.DictReader(f))
        for row in inventory:
            service = row["service"]
            op_name = row["operation"]
            if service not in services:
                errors.append(f"inventory service {service} missing from iam-request-resources.json")
                continue
            ns = services[service]["namespace"]
            key = f"{ns}:{op_name}"
            if key not in operations and key not in known:
                errors.append(f"inventory operation {service}:{op_name} ({key}) is unmapped")

        namespaces_doc = docs["iam-service-namespaces.json"].get("serviceNamespaces", [])
        assert_sorted_unique("serviceNamespaces", namespaces_doc, "iam-service-namespaces.serviceNamespaces")

        aa = docs["iam-authorized-actions.json"]
        for key, actions in aa.get("operationActions", {}).items():
            assert_sorted_unique(key, actions, f"operationActions.{key}")
        for key, comps in aa.get("companions", {}).items():
            acts = [c.get("action", "") for c in comps]
            if acts != sorted(acts) or len(acts) != len(set(acts)):
                errors.append(f"iam-authorized-actions.json: companions for {key} not sorted/unique")
        for key, actions in aa.get("actionsWithoutResourceTypes", {}).items():
            assert_sorted_unique(key, actions, f"actionsWithoutResourceTypes.{key}")

        ro = docs["iam-returned-only-if.json"]
        ro_ops = ro.get("operations", {})
        if not isinstance(ro_ops, dict) or not ro_ops:
            errors.append("iam-returned-only-if.json: operations must be a non-empty object")
        aa_operation_actions = aa.get("operationActions", {})
        known_actions = set()
        for actions in aa_operation_actions.values():
            known_actions.update(actions)
        for actions in aa.get("authorizedActions", {}).values():
            known_actions.update(actions.values())
        for actions in aa.get("actionsWithoutResourceTypes", {}).values():
            known_actions.update(actions)
        for key, entry in ro_ops.items():
            if ":" not in key or key.startswith(":") or key.endswith(":"):
                errors.append(f"iam-returned-only-if.json: invalid operation key {key}")
            if key not in operations:
                errors.append(f"iam-returned-only-if.json: operation {key} is not mapped in iam-request-resources.json")
            fields = entry.get("fields", []) if isinstance(entry, dict) else None
            if not isinstance(fields, list) or not fields:
                errors.append(f"iam-returned-only-if.json: {key} has no fields")
                continue
            seen = set()
            prev_key = None
            for field in fields:
                if not isinstance(field, dict):
                    errors.append(f"iam-returned-only-if.json: {key} has non-object field")
                    continue
                errors.extend(validate_returned_only_field(field, f"iam-returned-only-if.json: {key}"))
                action = field.get("action", "")
                if action not in known_actions:
                    errors.append(f"iam-returned-only-if.json: {key} field {field.get('path')} action {action!r} is not a known authorized action")
                if field.get("source") == "aws-service-reference+botocore-documentation" and action not in aa_operation_actions.get(key, []):
                    errors.append(f"iam-returned-only-if.json: {key} field {field.get('path')} action {action!r} is not in the operation's AuthorizedActions")
                sort_key = (
                    str(field.get("path", "")),
                    str(field.get("in", "")),
                    str(field.get("wireName", "")),
                    str(field.get("action", "")),
                )
                if sort_key in seen:
                    errors.append(f"iam-returned-only-if.json: {key} duplicate field {sort_key}")
                seen.add(sort_key)
                if prev_key is not None and sort_key < prev_key:
                    errors.append(f"iam-returned-only-if.json: {key} fields are not sorted")
                prev_key = sort_key

        ck = docs["iam-condition-keys.json"]
        for key, types in ck.get("types", {}).items():
            assert_sorted_unique(key, types, f"condition-keys.types.{key}")
        for section in ("namespaceKeys", "actionKeys"):
            for key, keys in ck.get(section, {}).items():
                assert_sorted_unique(key, keys, f"condition-keys.{section}.{key}")
        for ns, rtypes in ck.get("resourceKeys", {}).items():
            for rtype, keys in rtypes.items():
                assert_sorted_unique(rtype, keys, f"condition-keys.resourceKeys.{ns}.{rtype}")

        gck = docs["iam-global-condition-keys.json"].get("keys", {})
        if len(gck) < MIN_GLOBAL_KEYS:
            errors.append(
                f"iam-global-condition-keys.json: expected at least {MIN_GLOBAL_KEYS} global condition keys, got {len(gck)}"
            )
        missing_global = sorted(REQUIRED_GLOBAL_KEYS - set(gck))
        if missing_global:
            errors.append(f"iam-global-condition-keys.json: missing required keys {missing_global}")
        for key, info in gck.items():
            if not info.get("type") or not info.get("valueType") or not info.get("section"):
                errors.append(f"iam-global-condition-keys.json: {key} missing type/valueType/section")
        if gck.get("aws:ResourceAccount", {}).get("always"):
            errors.append("iam-global-condition-keys.json: aws:ResourceAccount must not be marked always")
        if gck.get("aws:username", {}).get("always"):
            errors.append("iam-global-condition-keys.json: aws:username must not be marked always")
        if gck.get("aws:username", {}).get("anonymous") is not False:
            errors.append("iam-global-condition-keys.json: aws:username must be anonymous=false")

        rck = docs["request-condition-keys.json"]
        for key, types in rck.get("keyTypes", {}).items():
            assert_sorted_unique(key, types, f"request-condition-keys.keyTypes.{key}")
        for action, keys in rck.get("actions", {}).items():
            assert_sorted_unique(action, keys, f"request-condition-keys.actions.{action}")
            if action not in rck.get("members", {}):
                errors.append(f"request-condition-keys.json: {action} missing members")
                continue
            if set(keys) != set(rck["members"][action]):
                errors.append(f"request-condition-keys.json: {action} keys/members mismatch")
            for key in keys:
                if key not in rck.get("keyTypes", {}):
                    errors.append(f"request-condition-keys.json: {action} key {key} missing from keyTypes")
                if not rck["members"][action].get(key):
                    errors.append(f"request-condition-keys.json: {action} key {key} has no member paths")
        for action in rck.get("members", {}):
            if action not in rck.get("actions", {}):
                errors.append(f"request-condition-keys.json: members entry {action} missing from actions")
        for action, mapping in rck.get("members", {}).items():
            for key, paths in mapping.items():
                assert_sorted_unique(key, paths, f"request-condition-keys.members.{action}.{key}")

        pr = docs["iam-passed-roles.json"]
        operation_actions = aa.get("operationActions", {})
        for key, info in pr.get("operations", {}).items():
            passed_to = info.get("passedTo", [])
            if not passed_to:
                errors.append(f"iam-passed-roles.json: {key} has no passedTo principals")
            assert_sorted_unique(key, passed_to, f"passed-roles.{key}.passedTo")
            roles = info.get("roles", [])
            if not roles:
                errors.append(f"iam-passed-roles.json: {key} has no roles")
            members = [r.get("member", "") for r in roles]
            if members != sorted(members) or len(members) != len(set(members)):
                errors.append(f"iam-passed-roles.json: roles for {key} not sorted/unique")
            for role in roles:
                if not role.get("member") or not role.get("passedTo"):
                    errors.append(f"iam-passed-roles.json: {key} has incomplete role entry")
                elif role["passedTo"] not in passed_to:
                    errors.append(
                        f"iam-passed-roles.json: {key} role {role['member']} passedTo {role['passedTo']} not in passedTo"
                    )
            if "iam:PassRole" not in operation_actions.get(key, []):
                errors.append(f"iam-passed-roles.json: {key} is not an iam:PassRole operation")
        for key, reason in pr.get("notRead", {}).items():
            if not reason:
                errors.append(f"iam-passed-roles.json: notRead {key} has no reason")
            if key in pr.get("operations", {}):
                errors.append(f"iam-passed-roles.json: {key} in both operations and notRead")

        na = docs["iam-no-auth-operations.json"]
        assert_sorted_unique("query", na.get("query", []), "no-auth.query")
        assert_sorted_unique("permissionless", na.get("permissionless", []), "no-auth.permissionless")
        for group in ("targets", "rest"):
            for key, ops in na.get(group, {}).items():
                assert_sorted_unique(key, ops, f"no-auth.{group}.{key}")

        rr = docs["rest-routes.json"]
        for service, models in rr.get("services", {}).items():
            if not isinstance(models, list) or not models:
                errors.append(f"rest-routes.json: service {service} must map to a non-empty model list")
                continue
            assert_sorted_unique(service, models, f"rest-routes.services.{service}")
            for model in models:
                if model not in rr.get("models", {}):
                    errors.append(f"rest-routes.json: service {service} maps to missing model {model}")
        for alias, target in rr.get("aliases", {}).items():
            if ":" not in alias or not target:
                errors.append(f"rest-routes.json: invalid alias entry {alias!r}")
                continue
            ns = alias.split(":", 1)[0]
            models = rr.get("services", {}).get(ns, [])
            if not any(
                target in rr.get("models", {}).get(model, {}).get("operations", {})
                for model in models
            ):
                errors.append(f"rest-routes.json: alias {alias} target {target} not found in service models")
        for model_name, model in rr.get("models", {}).items():
            for op_name, route in model.get("operations", {}).items():
                if not route.get("method") or route.get("method") not in HTTP_METHODS:
                    errors.append(f"rest-routes.json: {model_name}.{op_name} invalid method")
                if not str(route.get("requestUri", "")).startswith("/"):
                    errors.append(f"rest-routes.json: {model_name}.{op_name} invalid requestUri")
                reqs = route.get("requires", {})
                for field in ("query", "headers"):
                    if field in reqs:
                        assert_sorted_unique(
                            op_name, reqs[field], f"rest-routes.{model_name}.{op_name}.requires.{field}"
                        )
    except Exception as e:
        errors.append(f"validation error: {e}")
    return errors


def botocore_provenance(data_dir: Path, explicit_dir: str | None) -> dict:
    if explicit_dir:
        return local_botocore_provenance(data_dir)
    return pinned_botocore_provenance()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true",
                        help="offline: validate table shape, checksums and inventory coverage")
    parser.add_argument("--botocore-dir", default=None,
                        help="directory containing botocore data (or botocore/data)")
    parser.add_argument("--source-dir", type=Path, default=None,
                        help="directory of saved Service Reference JSON files")
    parser.add_argument("--output-dir", type=Path, default=OUTPUT_DIR, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.check:
        errors = validate_offline(args.output_dir)
        if errors:
            for error in errors:
                print(f"error: {error}", file=sys.stderr)
            return 1
        print(f"aws iam data tables OK ({len(TABLE_FILES)} tables, checksums verified)")
        return 0
    data_dir = find_botocore_data_dir(args.botocore_dir)
    provenance = botocore_provenance(data_dir, args.botocore_dir)
    botocore = Botocore(data_dir, provenance)
    retrieved = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    tables = build_tables(botocore, args.source_dir, retrieved)
    try:
        write_tables(tables, args.output_dir)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
