"""Scientific data engineering; local execution only."""
from .foundation import doctor, capabilities
from .contracts import Dataset, DatasetSchema, Field, DataError
from .storage import Project, Conflict
from .planner import execute, validate_plan, Result
from .ingest import ImportSpec, import_dataset, import_bytes, preview
from .profile import profile
from .quality import validate_quality
from .catalog import catalog, compare
__version__ = "0.1.0"
__all__ = ["doctor", "capabilities", "Dataset", "DatasetSchema", "Field", "DataError", "Project", "Conflict", "execute", "validate_plan", "Result", "ImportSpec", "import_dataset", "import_bytes", "preview", "profile", "validate_quality", "catalog", "compare"]
