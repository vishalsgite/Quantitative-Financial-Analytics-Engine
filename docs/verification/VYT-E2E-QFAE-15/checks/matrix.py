"""Join the frozen owner register with the reviewed production and evidence routes."""
import csv,sys
from pathlib import Path
here=Path(__file__).resolve().parents[1]
v=here.parent
src=v/'VYT-E2E-QFAE-01-R2/21-QFAE-FUTURE-IMPLEMENTATION-BACKLOG.tsv'
def rows(f):
    with f.open(encoding='utf-8-sig') as source:return list(csv.reader(source,delimiter='\t'))[1:]
owner=rows(src)
prior=rows(v/'VYT-E2E-QFAE-14/backlog.tsv')
assert len(owner)==len(prior)==105
groups={}
def route(start,end,impl,block,policy,method,check,need):
    for i in range(start,end+1):
        assert i not in groups
        groups[i]=(impl,block,policy,method,check,need)
route(1,2,'HistoryPricing.invert + ProviderPricing.calculate','chains.options + authority.prices','policy.model, rate, dividend, volMin/Max','discounted European price with own-mark Brent inversion','Q2 PRICE grid + Q14 marks','compatible synchronous spot or exact future and approved INR curve')
route(3,3,'Models.tree','research.cuts','research','recombining European backward induction, valid probability required','Q12 reference + price grid','odd/even convergence and supported carry')
route(4,4,'Simulation + ResearchPortfolio','research.cuts','research','seeded common-factor risk-neutral paths, paired uncertainty','Q12 controls + five prelive repeats','model and sampling uncertainty, no physical likelihood')
route(5,5,'Transform.price + Calibration','research.cuts','research','characteristic function quadrature, bounded multi-start fit','Q12 reference and QuantLib overlay','identified independent tenors and held-out observations')
route(6,6,'Models.smile + Calibration','research.cuts','research','Hagan lognormal, supported positive domain only','Q12 reference + grid','wing and beta identification')
route(7,7,'Distribution.local','research.cuts.local','research','Dupire support interior, positive convexity and independent propagation','Q12 reference','smooth independent multi-tenor calls')
route(8,8,'Models.mixture','research.cuts','research','compensated Poisson mixture with tail budget','ResearchIsolationTest + Q12 overlay','identifiable intensity and jump law')
route(9,16,'BlackScholesFormula.Prepared.evaluate','chains.options.inversionCheck + authority.prices','policy.model','raw analytical mixed partial, elapsed calendar time, fixed pricing coordinate','Q08 GreekProbe + Q11/Q12 reference','coherent premium, carry and model coordinates')
route(17,22,'Sensitivities + ExposureHistory.replay','exposure.cuts','exposure','higher coordinate partial or conditioned elasticity. No additive lambda','Q08 GreekProbe + ExposureTest','nondegenerate sensitivity domain and compatible marks')
route(23,24,'ExposureHistory.replay','exposure.cuts','exposure','dated quantities once, explicitly separate position signs','ExposureTest + Q11 reference','dated multiplier and signed scenario, inventory unknown')
route(25,25,'GammaProfile','exposure.cuts','exposure','verified sign-changing root, not a small residual','ExposureTest + Q10 Findings','supported transformed profile')
route(26,26,'ExposureHistory.migrate','exposure.cuts','exposure','paired revisions and driver decomposition','ExposureTest','identical scope and dated baselines')
route(27,27,'Hedge + ExposureHistory','exposure.cuts','exposure','scenario delta change, no execution forecast','ExposureTest','explicit positions, units and transport')
route(28,32,'HistoryAnalytics.window + volatility.realized','windows','policy.frames, lookback, annualPeriods','OHLC log estimator with estimator-specific degrees of freedom','HistoryTest + Q07 controls','complete positive price window, matching sessions')
route(33,34,'HistoryAnalytics.window','windows','policy.frames, lookback','integrated log squares with separate session boundaries','HistoryTest + metrics.py','consecutive qualified closes, overnight requires previous day')
route(35,39,'Variation.measure + AdvancedVolatility.replay','volatility.path','advanced.rules','contiguous clock-aware log sample and comparable horizons','AdvancedTest + Q12 controls','supported cadence and lag population')
route(40,40,'Variation + Extremes + ResearchStudy','volatility.path + research.cuts.market','advanced + research','jump variation and separate model-specific tests under sampling assumptions','Q12 controls + ResearchTest','micromarket noise and detector calibration')
route(41,43,'Variation + AdvancedVolatility.replay','volatility.contracts + path','advanced','matching revisions and session baselines, withheld across holes','AdvancedTest','same expiry, clock, inversion and prior coverage')
route(44,44,'AdvancedVolatility + ResearchStudy','volatility.spreads + research.cuts','advanced + research','compatible variance horizon. Ex-post is evaluation only','ResearchTest + Q12 reference','external physical expectation and compatible option strip')
route(45,45,'Variation.regime','volatility.path.regime','advanced.rules','normalised comparable samples with warmup and hysteresis','AdvancedTest','prior-only qualified sample')
route(46,52,'SmileCalibration + SurfaceHistory','volatility.surfaces','advanced.fit','supported log-forward total variance curves and comparable changes','AdvancedTest + Q12 reference','arbitrage checks, synchronized strikes and tenors')
route(53,53,'Distribution + ResearchStudy','research.cuts.densities','research','discount-adjusted call curvature and supported mass','ResearchTest + Q12 reference','no artificial normalization of missing tails')
route(54,59,'Positioning.history','positioning.cuts.instruments','policy.positioning','joint price and OI quadrants or derivatives with ambiguity gates','PositioningTest','dated quantity and predecessor, no participant identification')
route(60,63,'PositionChain + Positioning.history','positioning.cuts.chains + expiryFlow','policy.positioning','same universe, matched weighted strikes and expiries','PositioningTest','complete roster and independent OI units')
route(64,65,'Positioning.history','positioning.cuts.instruments','policy.positioning','prior cohort and activity ratios','PositioningTest','interval volume, verified OI predecessor')
route(66,67,'PositionFutures + Positioning.history','positioning.cuts.futures','policy.positioning','same-maturity basis and separately paired contracts','PositioningTest','exact expiry and simultaneous near/next snapshots')
route(68,68,'Relationships + Econometrics','analytics.relationships','analytics.pairs','synchronized returns and identified error correction diagnostics','Q10 reference','sufficient data, rank, stability and stationarity')
route(69,76,'MarketTape.replay + Liquidity','liquidity.series','tape','native sequence updates, separate depth movement and traded evidence','Q06 tests + Q14 packet witness','compatible sides and observed sequence, no implied execution')
route(77,81,'MarketTape + TradeFlow + Liquidity','liquidity.series','tape','qualified trade response and descriptive sign estimates','Q06 controls + Q10 replay','trade-level evidence and turnover, no participant identity')
route(82,82,'MarketTape.replay','liquidity.comparisons','tape','clock-qualified cross-series diagnostics','Q06 controls','compatible clocks and depth products')
route(83,83,'IndiaVix + ExchangeStudy','exchange.cuts','exchange','dated option strip and near/next variance interpolation','ExchangeTest + Q09 oracle','publisher precision and official inputs')
route(84,85,'AdvancedVolatility.replay','volatility.context','advanced.vix','contextual annual points, matching interval only','AdvancedTest','qualified dated India VIX observations')
route(86,87,'Technicals + DescriptiveStudy','analytics.intervals','analytics.indicators','causal completed candles, anchored opening range and recursive segment reset','Q10 and Q11 reference','complete warm-up, real turnover for VWAP')
route(88,89,'PriceProfile + DescriptiveStudy','analytics.profiles','analytics.profile','separate trade vs inferred volume bins and TPO visits','Q10 and Q11 reference','residence and transaction profile need native coverage')
route(90,90,'SampleStats.describe','analytics.intervals','analytics.tail','stable moments and exact decimal empirical loss rank','Q10 and Q11 reference','compatible return history and sufficient tail sample')
route(91,92,'Relationships + DescriptiveStudy','analytics.relationships','analytics.pairs','paired rolling windows and signed lag grid','Q10 reference + Causality','native precision, session alignment and complete response')
route(93,93,'AsyncStudy','analytics.asynchronous','analytics.clock','strict positive-duration overlap and refresh clocks','Q10 brute-force reference','ordered native prices, no halt interpolation')
route(94,94,'Relationships','analytics.relationships','analytics.pairs','Pearson, rank and conditioned controls','Q10 reference','nonconstant synchronous series')
route(95,95,'Econometrics','analytics.relationships.tests','analytics.tests','residual-specific critical values and deterministic terms','Q10 reference','identified integration order, stable sample')
route(96,96,'SampleStats + DescriptiveStudy + Extremes','analytics.intervals + research.cuts.market','analytics.threshold, research','prior cohort deviations and separate tail diagnostics','Q10/Q11 reference + Q12 controls','authorized cohorts, external empirical validation')
route(97,97,'Payoff + PortfolioStudy','portfolio.results','portfolio','common-expiry exact nonnegative price pieces and cash ledger','Q11 reference + ResearchIsolationTest','conditional terms, actual charges and margin outside model')
route(98,98,'PortfolioScenarios + PortfolioHistory + ResearchPortfolio','portfolio.results + research.cuts.packages','portfolio, historyShock, research','shared coordinates, settlement plus surviving-leg repricing','Q11/Q12 reference + ResearchIsolationTest','qualified path, no nonlinear cost root guarantee')
route(99,100,'IndexReplay + ExchangeStudy','exchange.cuts','exchange','dated free float numerator and divisor, comparative basket isolated','ExchangeTest + Q09 reference','official membership, divisor and determinations')
route(101,101,'Settlement + ExchangeStudy','exchange.cuts','exchange','venue-specific coverage and nested turnover reconciliation','ExchangeTest','licensed effective rules, official settlement references')
boundary={1:'IV, ERROR',2:'IV, ERROR',28:'HISTORICAL, ANNUAL',33:'REALIZED',38:'BIPOWER',
          40:'JUMP proxy',45:'REGIME_DURATION',46:'raw SVI restricted reference only',
          47:'ATM_IV, SKEW, CURVATURE, RISK_REVERSAL',49:'TERM_IV_SPREAD and FORWARD_VOL from qualified SSVI terms',
          58:'OI_CHANGE only',62:'PCR_OI level only',66:'BASIS',69:'TOP_IMBALANCE snapshot only',
          76:'SPREAD snapshot only',86:'LOG_RETURN',87:'SMA, EMA, RSI, ATR',91:'CORRELATION',94:'CORRELATION'}
for i in range(9,17):boundary[i]=owner[i-1][2].upper()
seen=set()
with (here/'requirements.tsv').open('w',encoding='utf8',newline='') as fp:
    out=csv.writer(fp,delimiter='\t',lineterminator='\n')
    out.writerow(['ID','Original item','Owner','Phase','Purpose and original evidence gate','Implementation','Entry','Source',
                  'Required fields','Provider availability','Eligibility','Method and assumptions','Configuration','Output',
                  'Persistence','Replay','Correction','Withdrawal','Boundary','Verification','Readiness','Remaining dependency','Verdict'])
    for i,(r,old) in enumerate(zip(owner,prior),1):
        id,_,item,kind,fields,who,gate,context,phase=r
        assert [id,item,who,phase]==old[:4] and id==f'QF-{i:03}' and id not in seen
        seen.add(id)
        row=[id,item,who,phase,gate]
        if i>101:
            row+=['none','disabled','future FE/S5',fields,'out of scope','none','no QFAE fitting','disabled','none',
                  'none','none','none','none','DOWNSTREAM_OWNED','no activation','excluded','FE/S5 acceptance','DOWNSTREAM_OWNED']
        else:
            impl,block,config,method,proof,need=groups[i]
            micro=69<=i<=82
            exchange=i in (83,99,100,101)
            scenario=i in (24,25,26,27,97,98)
            research=3<=i<=8 or i==53
            source=('MarketTape snapshot and qualified flow' if micro else 'dated methodology evidence' if exchange else
                    'qualified historical chains and explicit assumption' if scenario or research else
                    'MBDC private selected price or qualified closing bar' if i in (1,2) or 9<=i<=16 else 'qualified historical slices plus '+config)
            upstream=('official evidence required' if exchange else 'native product continuity required' if micro else
                      'synthetic operator grants only for native pricing, authorized archive required for market validation')
            eligibility='same scope and knowledge, complete dependencies, '+need
            exposure=boundary.get(i,'restricted reference only')
            if i in (1,2) or 9<=i<=16 or 46<=i<=49:exposure='MODEL_ESTIMATE '+exposure
            elif i in boundary:exposure='DERIVED '+exposure
            elif scenario:exposure='HYPOTHETICAL reference'
            elif research:exposure='CONDITIONAL_RISK_NEUTRAL or CALIBRATION_ONLY reference'
            elif i==44:exposure='trailing reference, ex-post EVALUATION_ONLY'
            partial={5,6,7,40,44,46,47,48,49,50,51,52,53,68,69,70,71,72,73,74,75,76,77,78,79,80,81,82,
                     83,84,85,87,88,89,95,96,97,98,99,100,101}
            status='IMPLEMENTED_PARTIAL' if i in partial else 'IMPLEMENTED_AND_VERIFIED'
            row+=[impl,'HistoryWorker.resume -> HistoryAnalytics.rebuild'+(' + MbdcImport.read' if i in (1,2) or 9<=i<=16 else ''),
                  source,fields,upstream,eligibility,method+' / '+item,config,block,
                  'private history result Kafka + history_projection','digest + capture at fixed market/knowledge',
                  'new predecessor-linked capture, rebuild '+block,'rank successor first, no obsolete values',
                  exposure,proof,'offline synthetic only, inactive by default. '+old[4],need,status]
        assert len(row)==23
        out.writerow(row)
print('frozen IDs, items, ownership and approved phases',len(seen))
