"""Where files live, and how untrusted filenames are made safe.

Paths stored in the database are *relative* to the storage root, using forward slashes:

    jobs/{job_id}/input/{sanitized_original_name}
    jobs/{job_id}/l{lease_token}/step{index}_{type}.{ext}

Step outputs include the lease token, so a worker that lost its lease can never overwrite files
written by the worker that took over.
"""

import re
import unicodedata
from uuid import UUID

DEFAULT_FILENAME = "upload"
MAX_FILENAME_BYTES = 200  # well under the common 255-byte filesystem limit

_UNSAFE_CHARS = re.compile(r"[^\w.\-]", flags=re.UNICODE)
_REPEATED_UNDERSCORES = re.compile(r"_{2,}")
_UNDERSCORES_BEFORE_DOT = re.compile(r"_+\.")


def sanitize_filename(name: str | None) -> str:
    """Turn a client-supplied filename into a safe single path component.

    Directory parts (`../`, `C:\\x\\`, `/abs/`) are dropped, unsafe characters become `_`,
    leading dots are removed (no hidden files, no `..`), and the length is bounded.
    """
    if not name:
        return DEFAULT_FILENAME

    name = name.replace("\x00", "")
    name = re.split(r"[\\/]", name)[-1]  # keep only the last component
    name = unicodedata.normalize("NFC", name)
    name = _UNSAFE_CHARS.sub("_", name)
    name = _REPEATED_UNDERSCORES.sub("_", name)
    name = _UNDERSCORES_BEFORE_DOT.sub(".", name)  # "report_.csv" -> "report.csv"
    name = name.lstrip(".").strip("_ ")

    if not name:
        return DEFAULT_FILENAME
    return _truncate_keeping_extension(name, MAX_FILENAME_BYTES)


def _truncate_keeping_extension(name: str, max_bytes: int) -> str:
    if len(name.encode()) <= max_bytes:
        return name
    stem, dot, extension = name.rpartition(".")
    if not dot or len(extension.encode()) > 16:  # no sensible extension: cut the whole name
        stem, extension = name, ""
    else:
        extension = "." + extension
    budget = max_bytes - len(extension.encode())
    stem = stem.encode()[:budget].decode(errors="ignore")  # never split a multi-byte character
    return stem + extension


def job_dir(job_id: UUID) -> str:
    return f"jobs/{job_id}"


def input_path(job_id: UUID, original_filename: str | None) -> str:
    return f"{job_dir(job_id)}/input/{sanitize_filename(original_filename)}"


def step_output_path(
    job_id: UUID, lease_token: int, step_index: int, step_type: str, extension: str
) -> str:
    return f"{job_dir(job_id)}/l{lease_token}/step{step_index}_{step_type}.{extension}"
