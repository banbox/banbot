package migrate

// The v0.9 factor engine kept its API in package factor, factor/statistics and factor/runner. The names below are
// the exported symbols of the packages they moved to (factor/core, factor/stat, factor/strategies/statarb); a test
// compares them with the source of those packages, so a rename there fails it.

const (
	factorPath     = "github.com/banbox/banbot/factor"
	factorCorePath = "github.com/banbox/banbot/factor/core"
	factorStatPath = "github.com/banbox/banbot/factor/stat"
	statisticsPath = "github.com/banbox/banbot/factor/statistics"
	runnerPath     = "github.com/banbox/banbot/factor/runner"
	statarbPath    = "github.com/banbox/banbot/factor/strategies/statarb"
)

var factorCoreNames = map[string]bool{
	"ADL": true, "ADOSC": true, "ADX": true, "ALMA": true, "ATR": true, "Abs": true, "ActiveFactorSIDs": true,
	"Add": true, "Aroon": true, "AroonDown": true, "AroonOsc": true, "AroonUp": true, "AsOfField": true,
	"AsOfNode": true, "AsOfRefAssetField": true, "BBands": true, "BatchFn": true, "Builder": true, "CCI": true,
	"CHOP": true, "CMF": true, "CS": true, "CVD": true, "CalendarClock": true, "ChaikinOsc": true, "Clip": true,
	"CloneFrame": true, "CloneSnapshotSpec": true, "CloneUniverse": true, "Compile": true, "Constant": true,
	"CsMean": true, "CsSum": true, "Custom": true, "DEMA": true, "DMI": true, "DecayLinear": true, "Div": true,
	"Donchian": true, "DonchianLower": true, "DonchianMid": true, "DonchianUpper": true, "EMA": true,
	"ER": true, "EpochClock": true, "ErrRoundExpired": true, "ErrRoundFrozen": true, "ErrRoundStale": true,
	"ErrSnapshotIncomplete": true, "ExprCatalog": true, "ExprDef": true, "ExprError": true, "ExprHelp": true,
	"ExprNames": true, "ExprShape": true, "Field": true, "Fin": true, "FinFieldAgeMS": true,
	"FinFieldPeriodEnd": true, "FinFieldPubMS": true, "FinInputSpec": true, "FinIsMeta": true,
	"FinRefText": true, "FinSet": true, "FinSource": true, "FinSourceField": true, "FinSweep": true,
	"FlagMember": true, "Frame": true, "Freeze": true, "Fresh": true, "GROUP": true, "GarmanKlassVol": true,
	"Ge": true, "GridClock": true, "GroupDemean": true, "GroupDemeanByField": true, "GroupZScore": true,
	"GroupZScoreByField": true, "Gt": true, "HMA": true, "Highest": true, "Hurst": true, "IchimokuBase": true,
	"IchimokuConversion": true, "IndexMember": true, "InputSpec": true, "InvalidRow": true, "KAMA": true,
	"KAMABy": true, "Kalman1D": true, "Keltner": true, "KeltnerLower": true, "KeltnerMid": true,
	"KeltnerUpper": true, "Lag": true, "Le": true, "Linear": true, "Log": true, "LookupExpr": true,
	"LookupOp": true, "Lowest": true, "Lt": true, "MACD": true, "MADWinsorize": true, "MFI": true, "MOM": true,
	"Max": true, "MaxExprWindow": true, "MaxIndicatorPeriod": true, "MaxQuantileBuckets": true, "Member": true,
	"MembershipSource": true, "Min": true, "MinusDI": true, "Missing": true, "MomentumVolatility": true,
	"Mul": true, "MultiResidual": true, "NATR": true, "Neg": true, "New": true, "NewFinSet": true,
	"NewFinSweep": true, "NewSession": true, "Node": true, "NodeKind": true, "NodeSpec": true,
	"NonFinite": true, "NotNumeric": true, "Null": true, "Number": true, "Numeric": true, "OBV": true,
	"OpCrossSection": true, "OpDef": true, "OpGroup": true, "OpKind": true, "OpPointwise": true,
	"OpTechnical": true, "OpWindow": true, "Operators": true, "ParamAny": true, "ParamDef": true,
	"ParamKind": true, "ParamNonNegative": true, "ParamPeriod": true, "ParamPositive": true,
	"ParamUnitInterval": true, "ParkinsonVol": true, "ParseTimeFrameMS": true, "PctRank": true, "Plan": true,
	"PlusDI": true, "Positive": true, "Pow": true, "Quantile": true, "QuantileGroupDemean": true,
	"QuantileGroupPctRank": true, "QuantileGroupRank": true, "QuantileGroupZScore": true, "RMA": true,
	"ROC": true, "RSI": true, "Rank": true, "Record": true, "RefAssetField": true, "RegisterExprForm": true,
	"RegisterOp": true, "Requirement": true, "Residual": true, "Return": true, "RobustZScore": true,
	"RollingCVD": true, "RoundBarrier": true, "RoundKey": true, "RoundToken": true, "SAR": true, "SMA": true,
	"STC": true, "ScopedInputSpec": true, "SectorCode": true, "SectorDemean": true, "SectorDemeanBy": true,
	"SectorPctRankBy": true, "SectorRankBy": true, "SectorZScore": true, "SectorZScoreBy": true,
	"Session": true, "SideInputs": true, "Sign": true, "Snapshot": true, "SnapshotIncompleteError": true,
	"SnapshotSpec": true, "SnapshotStatus": true, "SortedSIDs": true, "Sqrt": true, "Stage": true,
	"StageCS": true, "StageKind": true, "StageTS": true, "Stale": true, "StaleFlag": true, "StdDev": true,
	"StepFn": true, "Stoch": true, "StreamKey": true, "Sub": true, "SubTF": true, "SubTFContext": true,
	"Supertrend": true, "SupertrendDir": true, "TEMA": true, "TR": true, "TRIMA": true, "TS": true,
	"TakerBuyRatio": true, "TsArgMax": true, "TsArgMin": true, "TsBeta": true, "TsCorr": true, "TsCov": true,
	"TsKurt": true, "TsProduct": true, "TsRSquare": true, "TsRank": true, "TsSkew": true, "TsSlope": true,
	"TsSum": true, "TsZScore": true, "Universe": true, "VWMA": true, "Valid": true, "Validity": true,
	"VolumeDelta": true, "Vortex": true, "VortexMinus": true, "VortexPlus": true, "WMA": true, "Warmup": true,
	"WeightedResidual": true, "Where": true, "WillR": true, "Winsorize": true, "YangZhangVol": true,
	"ZScore": true,
}

var factorStatNames = map[string]bool{
	"ADFResult": true, "ADFSpec": true, "AugmentedDickeyFuller": true, "BandConfig": true,
	"BandModeMomentum": true, "BandModeReversion": true, "BandTrader": true, "CopulaAuto": true,
	"CopulaClayton": true, "CopulaConditionalCDF": true, "CopulaConfig": true, "CopulaEmpirical": true,
	"CopulaFamily": true, "CopulaFrank": true, "CopulaGaussian": true, "CopulaGumbel": true,
	"CopulaLogDensity": true, "CopulaParameterFromTau": true, "CopulaPoint": true, "CopulaProbitScore": true,
	"CopulaTrader": true, "DefaultRandomForestConfig": true, "EmpiricalCopulaConditionalCDF": true,
	"EngleGranger": true, "EventSpan": true, "EventUniqueness": true, "FactorNeutralWeights": true,
	"FitOU": true, "FitPCA": true, "FrankDebye1": true, "FrankThetaFromTau": true, "HurstExponent": true,
	"Johansen": true, "JohansenMaxEigCriticalValues": true, "JohansenResult": true, "JohansenSpec": true,
	"JohansenTraceCriticalValues": true, "KalmanObservation": true, "KalmanPair": true, "KendallTau": true,
	"MeanStd": true, "NeutralAllocation": true, "NewBandTrader": true, "NewCopulaTrader": true,
	"NewRollingCopula": true, "NewRollingReturnCorr": true, "NewRollingSpread": true,
	"NewSpreadEstimator": true, "NormCDF": true, "NormInv": true, "OU": true, "PCAModel": true,
	"RandomForest": true, "RandomForestConfig": true, "RankUniforms": true, "Regress": true, "Regression": true,
	"RestoreRandomForest": true, "RollingCopula": true, "RollingReturnCorr": true, "RollingSpread": true,
	"SequentialBootstrap": true, "SpreadEstimate": true, "SpreadEstimator": true, "SpreadModelConfig": true,
	"SpreadModelCopula": true, "SpreadModelKalman": true, "SpreadModelLogOLS": true, "SpreadModelRatio": true,
	"SpreadModelRawOLS": true, "SpreadModelReturnDiff": true, "SpreadModelTLS": true, "SpreadPoint": true,
	"TrainRandomForest": true, "TrainSequentialBootstrapForest": true, "ValidateCopulaFamily": true,
	"ValidateSpans": true, "WilderRSI": true,
}

// statarbNames are the pair/basket strategy builders that moved from runner to statarb; the Register* functions
// among them take the registry as their first argument.
var statarbNames = map[string]bool{
	"BasketDef": true, "BasketsSpec": true, "BuildBasketsParamsRegistration": true,
	"BuildBasketsRegistration": true, "BuildResidualStatArbParamsRegistration": true,
	"BuildResidualStatArbRegistration": true, "NewScriptEntryFilter": true, "Pair": true,
	"PairFilterContext": true, "PairsSpec": true, "RegisterBaskets": true, "RegisterBasketsParams": true,
	"RegisterPairs": true, "RegisterResidualStatArb": true, "RegisterResidualStatArbParams": true,
	"RegisterRollingPairs": true, "RegisterScriptPairs": true, "RegisterScriptRollingPairs": true,
	"ResidualStatArbSpec": true, "RollingPairsSpec": true,
}
