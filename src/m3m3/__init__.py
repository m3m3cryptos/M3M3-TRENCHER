"""M3M3 Trencher canonical package.

The current runtime still exposes compatibility entrypoints under ``scanner/``.
New stable contracts belong under ``src/m3m3`` and are introduced incrementally.
"""

from m3m3.core import config as _config  # Load the repository-local environment once.

__all__ = ["__version__"]
__version__ = "1.3.0"
