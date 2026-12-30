package com.qfae.ingestion.shadow;

import com.qfae.pricing.research.Distribution;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.*;
import static com.qfae.ingestion.shadow.AdvancedTest.FIT;
import static com.qfae.volatility.implied.SmileCalibration.*;
import static org.junit.jupiter.api.Assertions.*;

class SmileInputTest {
    private static final List<Slice> GRID=AdvancedTest.surface(-.25,1,.20);
    private static final Distribution.Policy RECOVERY=new Distribution.Policy(16,8,1e-12,.5,.1);

    private static Slice edit(Slice a,Instant expiry,double years,String basis,List<Node> nodes) {
        return new Slice(expiry,years,a.forward(),a.discount(),basis,nodes,0);
    }

    @Test void twoRoundedLogCoordinatesCannotTurnOneStrikeIntoTwoObservations() {
        var a=GRID.getFirst();
        var nodes=new ArrayList<>(a.nodes());
        var n=nodes.get(3);
        nodes.add(4,new Node(n.strike(),Math.nextUp(n.k()),n.w(),n.bidW(),n.askW(),n.projected(),"duplicate"));
        var duplicate=edit(a,a.expiry(),a.years(),a.basis(),nodes);
        assertEquals("INVALID_OR_DUPLICATE_STRIKE",raw(duplicate,FIT,null,false).status());
        var curves=calibrate(GRID,FIT,null).curves();
        assertEquals("INVALID_OR_DUPLICATE_STRIKE",assertThrows(IllegalArgumentException.class,()->
                Distribution.local(duplicate,curves.getFirst().ssvi().parameters(),GRID.get(1),
                        curves.get(1).ssvi().parameters(),RECOVERY)).getMessage());
    }

    @Test void missingExpiryFailsBeforeTermsSeedsAndRecovery() {
        var fit=calibrate(GRID,FIT,null);
        assertTrue(fit.valid());
        for(int i=0;i<GRID.size();i++) {
            var a=GRID.get(i);
            var r=fit.curves().get(i).ssvi().parameters();
            var missing=edit(a,null,a.years(),a.basis(),a.nodes());
            var revised=new ArrayList<>(GRID);
            revised.set(i,missing);
            var result=calibrate(revised,FIT,fit);
            assertEquals("MISSING_EXPIRY",result.status());
            assertTrue(result.curves().isEmpty());
            assertTrue(result.terms().isEmpty());
            assertNull(result.joint());
            assertNull(result.constantIv());
            assertEquals("MISSING_EXPIRY",raw(missing,FIT,r,true).status());
            assertEquals("MISSING_EXPIRY",assertThrows(IllegalArgumentException.class,
                    ()->Distribution.law(missing,r,.05,RECOVERY)).getMessage());
            assertThrows(IllegalArgumentException.class,()->Distribution.local(missing,r,a,r,RECOVERY));
            assertThrows(IllegalArgumentException.class,()->Distribution.local(a,r,missing,r,RECOVERY));
            assertThrows(IllegalArgumentException.class,()->diagnose(missing,r,32));
        }
        assertEquals(fit,calibrate(GRID,FIT,null));
    }

    @Test void malformedTermsAndUnbracketedStrikesStayUnavailable() {
        Slice a=GRID.get(0), b=GRID.get(1);
        for(var end:List.of(a.expiry(),a.expiry().minusSeconds(1)))
            assertEquals("INCOMPATIBLE_GRID",calibrate(List.of(a,edit(b,end,b.years(),b.basis(),b.nodes())),FIT,null).status());
        for(var next:List.of(b.years(),a.years())) {
            var invalid=edit(b,b.expiry(),next,"different basis",b.nodes());
            assertFalse(calibrate(List.of(a,invalid),FIT,null).valid());
        }
        assertFalse(calibrate(List.of(a,edit(b,b.expiry(),a.years(),a.basis(),b.nodes())),FIT,null).valid());
        assertFalse(calibrate(List.of(b,a),FIT,null).valid());
        assertEquals("MATURITY_COVERAGE",calibrate(List.of(),FIT,null).status());
        assertFalse(calibrate(List.of(a),FIT,null).valid());
        assertFalse(raw(edit(a,a.expiry(),a.years(),null,a.nodes()),FIT,null,false).valid());
        assertEquals("STRIKE_COVERAGE",raw(edit(a,a.expiry(),a.years(),a.basis(),List.of()),FIT,null,false).status());
        assertThrows(IllegalArgumentException.class,()->edit(a,a.expiry(),a.years(),a.basis(),null));
        var wing=a.nodes().subList(9,15);
        assertNull(linear(wing,0));
        assertEquals("ATM_UNBRACKETED",raw(edit(a,a.expiry(),a.years(),a.basis(),wing),FIT,null,false).status());
        var order=new ArrayList<>(a.nodes());
        Collections.swap(order,2,3);
        assertFalse(raw(edit(a,a.expiry(),a.years(),a.basis(),order),FIT,null,false).valid());
        order.set(3,order.get(2));
        assertFalse(raw(edit(a,a.expiry(),a.years(),a.basis(),order),FIT,null,false).valid());
        for(double bad:new double[]{0,-.1,Double.NaN,Double.POSITIVE_INFINITY}) {
            assertFalse(raw(edit(a,a.expiry(),bad,a.basis(),a.nodes()),FIT,null,false).valid());
            assertFalse(raw(new Slice(a.expiry(),a.years(),bad,1,a.basis(),a.nodes(),0),FIT,null,false).valid());
            assertFalse(raw(new Slice(a.expiry(),a.years(),a.forward(),bad,a.basis(),a.nodes(),0),FIT,null,false).valid());
            var rows=new ArrayList<>(a.nodes());
            var n=rows.get(1);
            rows.set(1,new Node(n.strike(),n.k(),bad,null,null,null,"bad"));
            assertFalse(raw(edit(a,a.expiry(),a.years(),a.basis(),rows),FIT,null,false).valid());
        }
        assertThrows(IllegalArgumentException.class,()->new Policy(6,2,0,4,32,1e-6,.1,.05,.01,.05,.2,true,true));
    }

    @Test void warmStartRequiresAValidPriorAndCurrentSupport() {
        var good=calibrate(GRID,FIT,null);
        assertTrue(calibrate(GRID,FIT,good).valid());
        var prior=new Surface("FITTED",List.of(),null,List.of(),null,"UNAVAILABLE");
        assertEquals("INVALID_WARM_START",calibrate(GRID,FIT,prior).status());
        var latest=new ArrayList<>(GRID);
        Slice a=GRID.getFirst();
        latest.set(0,edit(a,a.expiry(),a.years()*1.5,a.basis(),a.nodes()));
        assertEquals("INVALID_WARM_START",calibrate(latest,FIT,good).status());
        var invalid=new Raw(Double.NaN,.2,.2,1,.5);
        assertEquals("INVALID_WARM_START",raw(a,FIT,invalid,true).status());
        var r=good.curves().getFirst().ssvi().parameters();
        assertThrows(IllegalArgumentException.class,()->Distribution.local(a,r,a,r,RECOVERY));
        var sparse=edit(a,a.expiry(),a.years(),a.basis(),List.of());
        assertThrows(IllegalArgumentException.class,()->Distribution.local(sparse,r,GRID.get(1),r,RECOVERY));
        assertThrows(IllegalArgumentException.class,()->Distribution.law(sparse,r,.05,RECOVERY));
    }
}
