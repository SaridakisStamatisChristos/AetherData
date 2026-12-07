"""Scientific data engineering; local execution only."""
from .foundation import doctor, capabilities
from .contracts import Dataset, DatasetSchema, Field, DataError
from .storage import Project, Conflict
from .planner import execute, validate_plan, Result, ExecutionCache, execute_and_commit, preview_plan
from .ingest import ImportSpec, import_dataset, import_bytes, preview
from .profile import profile
from .quality import validate_quality
from .catalog import catalog, compare
from .cleaning import fit_imputation
from .joins import join, append
__version__="0.1.0"
__all__=["doctor","capabilities","Dataset","DatasetSchema","Field","DataError","Project","Conflict","execute","validate_plan","Result","ExecutionCache","execute_and_commit","preview_plan","ImportSpec","import_dataset","import_bytes","preview","profile","validate_quality","catalog","compare","fit_imputation","join","append"]

from .exports import export_dataset, read_export
from .envelope import write_envelope, read_envelope
from .preprocess import fit_standardization
__all__ += ["export_dataset","read_export","write_envelope","read_envelope","fit_standardization"]
