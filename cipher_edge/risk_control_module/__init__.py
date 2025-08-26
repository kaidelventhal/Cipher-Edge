# cipher_edge/risk_control_module/__init__.py
from typing import Dict, Type

# Import all sizers and their registry
from .position_sizer import (
    ATRBasedPositionSizer,
    BasePositionSizer,
    FixedFractionalPositionSizer,
    MLConfidencePositionSizer,
    OptimalFPositionSizer,
    POSITION_SIZER_REGISTRY,
)
# Import all stop managers
from .parabolic_sar_stop import ParabolicSARStop
from .stop_manager import ATRStopManager, BaseStopManager, PercentageStopManager
from .triple_barrier_stop import StopTriggerType, TripleBarrierStop
from .risk_manager import RiskManager

STOP_MANAGER_REGISTRY: Dict[str, Type[BaseStopManager]] = {
    "PercentageStopManager": PercentageStopManager,
    "ATRStopManager": ATRStopManager,
    "ParabolicSARStop": ParabolicSARStop,
    "TripleBarrierStopManager": TripleBarrierStop,
}

logger_name = "CipherEdge.risk_control_module"