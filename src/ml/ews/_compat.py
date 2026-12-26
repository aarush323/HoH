"""Unpickling shim for the reference-repo artifacts.

The pre-trained ``bundle.joblib`` was pickled in the reference repo, where the
package was imported as ``ews.*``. Python pickles store classes by
``module.QualName``, so loading the bundle here requires the names ``ews``,
``ews.features`` (``CategoryCodec``, ``SeqScaler``) and ``ews.stacking``
(``Calibrator``) to resolve. ``register_legacy_aliases()`` maps those names to
the ported ``src.ml.ews`` modules so the verified pre-trained artifacts load
unchanged. Bundles re-trained by ``scripts/train_ews.py`` pickle under the new
``src.ml.ews.*`` paths and resolve normally without the shim.
"""
import sys
from typing import Sequence

_LEGACY_MODULES: Sequence[str] = (
    "ews",
    "ews.config",
    "ews.data",
    "ews.features",
    "ews.tabular",
    "ews.sequence",
    "ews.stacking",
    "ews.prefilter",
    "ews.explain",
    "ews.metrics",
    "ews.inference",
)

_registered = False


def register_legacy_aliases() -> None:
    """Idempotently alias ``ews.*`` import names to this package's modules."""
    global _registered
    if _registered:
        return
    from . import (config, data, explain, features, inference, metrics,  # noqa: F401
                   prefilter, sequence, stacking, tabular)

    mapping = {
        "ews": sys.modules["src.ml.ews"],
        "ews.config": config,
        "ews.data": data,
        "ews.features": features,
        "ews.tabular": tabular,
        "ews.sequence": sequence,
        "ews.stacking": stacking,
        "ews.prefilter": prefilter,
        "ews.explain": explain,
        "ews.metrics": metrics,
        "ews.inference": inference,
    }
    for name, mod in mapping.items():
        sys.modules.setdefault(name, mod)
    _registered = True
