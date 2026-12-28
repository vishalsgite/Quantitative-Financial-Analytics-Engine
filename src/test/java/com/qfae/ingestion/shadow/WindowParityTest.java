package com.qfae.ingestion.shadow;

import com.qfae.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.qfae.volatility.realized.PointInTimeVolatility;
import java.math.BigDecimal;
import java.util.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.ContractDayTest.*;
import static com.qfae.ingestion.shadow.HistoricalReplay.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.SPOT;
import static org.junit.jupiter.api.Assertions.*;

class WindowParityTest {
    @ParameterizedTest
    @ValueSource(strings={"ONE_MINUTE","THREE_MINUTE","FIVE_MINUTE","TEN_MINUTE","FIFTEEN_MINUTE",
            "THIRTY_MINUTE","ONE_HOUR"})
    void datedDerivativeChartsAndLiveShapedWindows(String frame) {
        for(int minutes:List.of(375,390)) for(int leg=0;leg<3;leg++) {
            var expiry=minutes==375?DATE:DATE.plusDays(7);
            var id=new UUID(minutes,401+leg);
            var b=new Binding(id,SPOT,"kite",401+leg,"NSE","NFO","leg"+leg,
                    leg==0?Product.FUTURE:Product.OPTION,expiry,leg==0?null:new BigDecimal("25000.00"),
                    leg==0?null:leg==1?Side.CE:Side.PE,new BigDecimal("0.05"),65,"spec-1");
            var end=OPEN.plusSeconds(minutes*60L);
            var expires=CLOSE.plusSeconds(minutes==375?0:7*86400);
            var manifest=new ReferenceSnapshot.Manifest("dated",List.of(
                    new ReferenceSnapshot.Entry(contract(SPOT,Product.SPOT,null),INITIAL,null,INITIAL,null),
                    new ReferenceSnapshot.Entry(b,INITIAL,null,INITIAL,expires)),
                    List.of(),List.of(day(b,end,INITIAL)));
            var slots=new ArrayList<PointInTimeVolatility.Slot>();
            var pins=new ArrayList<Row>();
            var ticks=new ArrayList<CanonicalObservation>();
            int seconds=switch(frame) {
                case "ONE_MINUTE" -> 60;
                case "THREE_MINUTE" -> 180;
                case "FIVE_MINUTE" -> 300;
                case "TEN_MINUTE" -> 600;
                case "FIFTEEN_MINUTE" -> 900;
                case "THIRTY_MINUTE" -> 1800;
                case "ONE_HOUR" -> 3600;
                default -> throw new AssertionError();
            };
            double variance=0;
            int prior=0;
            for (int i=0;i*seconds<minutes*60;i++) {
                var t=OPEN.plusSeconds((long)i*seconds);
                var through=t.plusSeconds(seconds).isAfter(end)?end:t.plusSeconds(seconds);
                var at=through.plusSeconds(2);
                var event=new UUID(leg+1,i);
                var c=100+((i*7)%5)+leg;
                if(i>0) variance+=Math.pow(Math.log((double)c/prior),2);
                prior=c;
                var chart=new OhlcBarObservation(b.providerToken(),frame,t,through,BigDecimal.valueOf(100),
                        BigDecimal.valueOf(107),BigDecimal.valueOf(98),BigDecimal.valueOf(c),400+i,true,false);
                slots.add(new PointInTimeVolatility.Slot(t,through,"dated-session"));
                pins.add(new Row(event,null,Action.ORIGINAL,new UUID(77,1),"chart",b,t,through,"r1",frame,at,at,chart,(long)i));
                ticks.add(new CanonicalObservation(1,event,new Source("candles",0,i,id.toString(),event,"CANDLE",
                        1,b.providerToken(),"fixture",null,null),b,new Clocks(through,null,null,null,at,at,at,at,at,at,
                        TimestampSource.EXCHANGE_WIRE),new Quality(true,Reason.ACCEPTED,true,"dated",false,expires),
                        new Candle(t,through,frame,chart.open(),chart.high(),chart.low(),chart.close(),400+i,(long)i,
                                3,true,false,at)));
            }
            var window=new PointInTimeVolatility.Request(id,"kite","dated","chart","all",frame,
                    PointInTimeVolatility.Basis.ADJACENT_INTRADAY,end,end.plusSeconds(60),250*minutes*60.0/seconds,slots);
            var input=new HistoricalReplay(manifest,pins.stream().map(HistoricalReplayTest::grant).toList(),pins.reversed());
            var expected=input.calculate(Mode.AS_KNOWN,window).result();
            assertEquals((minutes*60+seconds-1)/seconds,expected.bars());
            assertEquals(variance,expected.intradayRealizedVariance(),1e-13);
            assertEquals(expected,input.calculate(Mode.AS_OBSERVED,window).result());
            var math=new PointInTimeVolatility();
            ticks.add(ticks.getFirst());
            assertEquals(expected,math.calculate(window,ticks.reversed()));
            if (minutes*60%seconds!=0) {
                assertEquals(PointInTimeVolatility.Status.INCOMPATIBLE_PERIODS,expected.status());
                assertNull(expected.parkinson());
            } else assertEquals(PointInTimeVolatility.Status.COMPLETE,expected.status());
            ticks.remove(1);
            assertEquals(PointInTimeVolatility.Status.MISSING_COVERAGE,math.calculate(window,ticks).status());
        }
    }
}
