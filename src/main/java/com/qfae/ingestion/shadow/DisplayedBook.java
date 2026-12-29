package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.List;

/**
 * Snapshot diagnostics, conditional on an independently admitted book. No order identities,
 * hidden size, participant classification, aggressor inference or execution guarantee.
 */
public final class DisplayedBook {
    private static final MathContext MC = MathContext.DECIMAL128;
    public record Level(int rank, BigDecimal price, long units, long orders) {
        public Level {
            if (rank < 1 || price.signum() < 0 || units < 0 || orders < 0
                    || price.signum() == 0 && (units != 0 || orders != 0))
                throw new IllegalArgumentException("Invalid displayed level");
        }
    }

    public record Side(long displayed, long insideBand, BigDecimal concentration, BigDecimal meanGapTicks,
                       BigDecimal ticksPerThousandUnits, long filled, long unfilled, BigDecimal vwap,
                       BigDecimal slippageFromTouch) {}
    public record Snapshot(int requested, int bidLevels, int askLevels, boolean partial,
                           BigDecimal mid, BigDecimal spreadBps, BigDecimal microprice,
                           BigDecimal imbalance, BigDecimal inverseRankImbalance, Side bids, Side asks) {}
    public record Change(List<BigDecimal> byRank, BigDecimal sum) {}

    private DisplayedBook() {}

    static String quality(int requested, List<Level> bids, List<Level> asks) {
        try {
            var b = visible(bids,requested,true);
            var a = visible(asks,requested,false);
            if (a.isEmpty() || b.isEmpty()) return "EMPTY_SIDE";
            if (b.getFirst().price.compareTo(a.getFirst().price)>0) return "CROSSED";
            return null;
        } catch (IllegalArgumentException malformed) {
            return "INVALID_RANK_OR_ORDER";
        }
    }

    public record Band(int nativeDepth, int viewDepth, boolean derived, BigDecimal bestBid, BigDecimal bestAsk,
                       BigDecimal spread, List<Long> bidCumulative, List<Long> askCumulative, Snapshot snapshot) {}

    /** Validate all native ranks before deriving any shorter prefix. */
    public static List<Band> bands(int capacity, List<Level> bids, List<Level> asks, BigDecimal tick,
                                   BigDecimal bandBps, long sweepUnits) {
        if (capacity != 5 && capacity != 20 && capacity != 200) throw new IllegalArgumentException("Depth");
        if (quality(capacity,bids,asks) != null) return List.of();
        var views = new ArrayList<Band>();
        for (int n : List.of(5,20,200)) {
            if (n > capacity) break;
            var b = bids.subList(0,Math.min(n,bids.size()));
            var a = asks.subList(0,Math.min(n,asks.size()));
            var bid = b.getFirst().price;
            var ask = a.getFirst().price;
            views.add(new Band(capacity,n,n != capacity,bid,ask,ask.subtract(bid),cumulative(b),cumulative(a),
                    measure(n,b,a,tick,bandBps,sweepUnits)));
        }
        return List.copyOf(views);
    }

    private static List<Long> cumulative(List<Level> side) {
        long sum = 0;
        var out = new ArrayList<Long>();
        for (var level : side) {
            sum = Math.addExact(sum,level.units);
            out.add(sum);
        }
        return List.copyOf(out);
    }

    public static Snapshot measure(int requested, List<Level> bids, List<Level> asks, BigDecimal tick,
                                   BigDecimal bandBps, long sweepUnits) {
        if (requested <= 0 || tick.signum() <= 0 || bandBps.signum() < 0 || sweepUnits <= 0)
            throw new IllegalArgumentException("Invalid display policy");
        var b = visible(bids, requested, true);
        var a = visible(asks, requested, false);
        if (a.isEmpty() || b.isEmpty()) return null;
        var bid = b.getFirst();
        var ask = a.getFirst();
        var spread = ask.price.subtract(bid.price);
        if (spread.signum() < 0) return null;
        BigDecimal mid = bid.price.add(ask.price).divide(BigDecimal.TWO);
        BigDecimal band = mid.multiply(bandBps).movePointLeft(4);
        Side buy = side(b, tick, mid, band, sweepUnits), sell = side(a, tick, mid, band, sweepUnits);
        BigDecimal micro = ask.price.multiply(decimal(bid.units)).add(bid.price.multiply(decimal(ask.units)))
                .divide(decimal(bid.units).add(decimal(ask.units)), MC);
        return new Snapshot(requested, b.size(), a.size(), b.size() < requested || a.size() < requested,
                mid, spread.movePointRight(4).divide(mid, MC), micro,
                ratio(decimal(buy.displayed),decimal(sell.displayed)), weightedImbalance(b,a), buy, sell);
    }

    private static BigDecimal decimal(long x) { return BigDecimal.valueOf(x); }
    private static BigDecimal ratio(BigDecimal x, BigDecimal y) { return x.subtract(y).divide(x.add(y),MC); }
    private static BigDecimal weightedImbalance(List<Level> b, List<Level> a) {
        BigDecimal left = BigDecimal.ZERO, right = BigDecimal.ZERO;
        for (int i=0; i<Math.max(b.size(),a.size()); i++) {
            long x = i<b.size() ? b.get(i).units : 0;
            long y = i<a.size() ? a.get(i).units : 0;
            var rank = decimal(i+1);
            var first = decimal(x).divide(rank,MC);
            left = left.add(first);
            right = right.add(x==y ? first : decimal(y).divide(rank,MC));
        }
        return ratio(left,right);
    }

    private static List<Level> visible(List<Level> levels, int requested, boolean bid) {
        if (levels.size() > requested) throw new IllegalArgumentException("Depth exceeds capacity");
        int count = 0;
        for (int i = 0; i < levels.size(); i++) {
            var row = levels.get(i);
            if (row.rank != i + 1) throw new IllegalArgumentException("Depth rank mismatch");
            if (row.units == 0 || row.price.signum() == 0) continue;
            if (count != i || i > 0 && row.price.compareTo(levels.get(i-1).price) != (bid ? -1 : 1))
                throw new IllegalArgumentException("Sparse or inverted side");
            count++;
        }
        return count==levels.size() ? levels : levels.subList(0,count);
    }

    record Sweep(long filled,long unfilled,BigDecimal cash) {}
    static Sweep sweep(List<Level> rows,long requested) {
        long left=requested;
        BigDecimal cash=BigDecimal.ZERO;
        for(var l:rows) {
            long take=Math.min(left,l.units);
            if(take>0) cash=cash.add(l.price.multiply(decimal(take)));
            left-=take;
            if(left==0) break;
        }
        return new Sweep(requested-left,left,cash);
    }

    private static Side side(List<Level> rows, BigDecimal tick, BigDecimal mid, BigDecimal band, long requested) {
        long sum = 0, inside = 0;
        BigDecimal squares = BigDecimal.ZERO;
        var low = mid.subtract(band);
        var high = mid.add(band);
        for (Level l : rows) {
            sum = Math.addExact(sum, l.units);
            if (l.price.compareTo(low)>=0 && l.price.compareTo(high)<=0) inside = Math.addExact(inside,l.units);
            var units = decimal(l.units);
            squares = squares.add(units.multiply(units));
        }
        var swept=sweep(rows,requested);
        long filled=swept.filled, left=swept.unfilled;
        BigDecimal vwap = swept.cash.divide(decimal(filled), MC);
        BigDecimal first = rows.getFirst().price;
        BigDecimal span = rows.getLast().price.subtract(first).abs().divide(tick, MC);
        return new Side(sum,inside,squares.divide(decimal(sum).multiply(decimal(sum)),MC),
                rows.size()==1 ? null : span.divide(decimal(rows.size()-1L),MC),
                rows.size()==1 ? null : span.movePointRight(3).divide(decimal(sum-rows.getFirst().units),MC),
                filled,left,vwap,vwap.subtract(first).abs());
    }

    /** Bid improvement adds current size, ask improvement subtracts current size.
     * Changes at the same price are signed size differences. Caller must attest continuity. */
    static Change change(List<Level> oldBids, List<Level> oldAsks, List<Level> bids, List<Level> asks, int capacity) {
        var beforeB = visible(oldBids,capacity,true);
        var beforeA = visible(oldAsks,capacity,false);
        var b = visible(bids,capacity,true);
        var a = visible(asks,capacity,false);
        int n = Math.min(Math.min(beforeB.size(),beforeA.size()),Math.min(b.size(),a.size()));
        if (n == 0 || b.getFirst().price.compareTo(a.getFirst().price)>0
                || beforeB.getFirst().price.compareTo(beforeA.getFirst().price)>0) return null;
        var deltas = new ArrayList<BigDecimal>();
        var sum = BigDecimal.ZERO;
        for (int i=0; i<n; i++) {
            var x = change(beforeB.get(i),b.get(i),1).subtract(change(beforeA.get(i),a.get(i),-1));
            deltas.add(x);
            sum=sum.add(x);
        }
        return new Change(List.copyOf(deltas),sum);
    }

    private static BigDecimal change(Level old, Level next, int sign) {
        int order = sign * next.price.compareTo(old.price);
        return order == 0 ? decimal(next.units - old.units) : order > 0 ? decimal(next.units) : decimal(-old.units);
    }
}
