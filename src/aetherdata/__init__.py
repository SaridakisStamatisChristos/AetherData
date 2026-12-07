"""Scientific data engineering; local execution only."""
from .foundation import doctor, capabilities
from .contracts import Dataset, DatasetSchema, Field, DataError
from .storage import Project, Conflict
from .planner import execute, validate_plan, Result
__version__ = "0.1.0"
__all__ = ["doctor", "capabilities", "Dataset", "DatasetSchema", "Field", "DataError", "Project", "Conflict", "execute", "validate_plan", "Result"]
