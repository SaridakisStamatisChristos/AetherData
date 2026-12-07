"""Scientific data engineering; local execution only."""
from .foundation import doctor, capabilities
from .contracts import Dataset, DatasetSchema, Field, DataError
__version__ = "0.1.0"
__all__ = ["doctor", "capabilities", "Dataset", "DatasetSchema", "Field", "DataError"]
