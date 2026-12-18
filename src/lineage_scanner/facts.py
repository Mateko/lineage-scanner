"""Facts about the whole repository that the extraction of a single file may consult.

They are computed before extraction, from every discovered file, and shipped to worker processes:

* ``catalog`` - known table schemas (``SELECT *`` expansion, column lineage),
* ``modules`` - Python modules of the project (cross-module calls),
* ``terraform`` - evaluated symbols of every Terraform module (references across a module's files),
* ``files`` - the repository's files, for documents that name others (``DefinitionUri: statemachine/x.json``),
* ``dagster`` - where the IO managers of Dagster code locations store each asset,
* ``application`` - the ORM models and API routes the repository's Python applications declare.

Each is optional: without it a file is analysed in isolation. The incremental cache records which questions a
file asked of them (:mod:`lineage_scanner.cache.trace`).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from lineage_scanner.analysis.code.application import ApplicationFacts
    from lineage_scanner.analysis.code.dagster_io import DagsterStorage
    from lineage_scanner.analysis.code.modules import ModuleResolver
    from lineage_scanner.analysis.iac.terraform import TerraformSymbols
    from lineage_scanner.analysis.sql.catalog import SchemaLookup


class RepositoryFiles(Protocol):
    """Read access to files below the repository root (paths relative to it; ``None`` outside or missing)."""

    def read(self, path: str) -> str | None: ...

    def files(self, directory: str) -> tuple[str, ...]: ...


@dataclass(frozen=True, slots=True)
class RepositoryFacts:
    catalog: SchemaLookup | None = None
    modules: ModuleResolver | None = None
    terraform: TerraformSymbols | None = None
    files: RepositoryFiles | None = None
    dagster: DagsterStorage | None = None
    application: ApplicationFacts | None = None
