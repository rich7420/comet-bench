import java.lang.reflect.*;
import java.util.*;
import java.util.concurrent.atomic.*;

// Does CometScalarSubquery.getSubquery (no lock) report "not found for plan" for a plan that is
// registered, while other plans are being registered under the class lock (as setSubquery does)?
// Each round puts the real static map back to its just-constructed state (empty, no table), then
// registers plan P followed by `others` plans, like the first stage with subqueries in a new JVM.
// Reads that overlap a reset are discarded (seqlock on `epoch`), so a reset cannot produce a miss.
// args: mode(plain|locked) readers others rounds [maxSeconds]
// run with --add-opens java.base/java.util=ALL-UNNAMED
public class SubqueryRace {
  public static void main(String[] a) throws Exception {
    boolean locked = a[0].equals("locked");
    int readers = Integer.parseInt(a[1]), others = Integer.parseInt(a[2]), rounds = Integer.parseInt(a[3]);
    double maxSec = a.length > 4 ? Double.parseDouble(a[4]) : 1e9;
    int done = 0;
    Class<?> c = Class.forName("org.apache.spark.sql.comet.CometScalarSubquery");
    Field f = c.getDeclaredField("subqueryMap");
    f.setAccessible(true);
    @SuppressWarnings("unchecked")
    HashMap<Long, HashMap<Long, Object>> map = (HashMap<Long, HashMap<Long, Object>>) f.get(null);
    Method get = c.getDeclaredMethod("getSubquery", Long.class, Long.class);
    get.setAccessible(true);
    Field table = HashMap.class.getDeclaredField("table");
    Field threshold = HashMap.class.getDeclaredField("threshold");
    table.setAccessible(true);
    threshold.setAccessible(true);
    final long P = 354L;

    AtomicLong epoch = new AtomicLong(0);
    AtomicBoolean stop = new AtomicBoolean(false);
    LongAdder found = new LongAdder(), notFound = new LongAdder(), other = new LongAdder(), discarded = new LongAdder();
    List<Thread> ts = new ArrayList<>();
    for (int r = 0; r < readers; r++) {
      Thread t = new Thread(() -> {
        while (!stop.get()) {
          long e1 = epoch.get();
          if ((e1 & 1) == 1) continue;
          int outcome;
          try {
            if (locked) { synchronized (c) { get.invoke(null, P, 315L); } }
            else get.invoke(null, P, 315L);
            outcome = 2;
          } catch (InvocationTargetException e) {
            Throwable x = e.getCause();
            if (x instanceof NullPointerException) outcome = 0;           // plan found (inner map empty)
            else if (String.valueOf(x.getMessage()).contains("not found for plan")) outcome = 1;
            else outcome = 2;
          } catch (IllegalAccessException e) { throw new RuntimeException(e); }
          if (epoch.get() != e1) { discarded.increment(); continue; }
          if (outcome == 0) found.increment(); else if (outcome == 1) notFound.increment(); else other.increment();
        }
      });
      t.start();
      ts.add(t);
    }
    long t0 = System.nanoTime();
    long nextKey = 1_000_000;
    for (int round = 0; round < rounds; round++) {
      if ((System.nanoTime() - t0) / 1e9 > maxSec) break;
      done = round + 1;
      epoch.incrementAndGet();                       // odd: reset in progress
      synchronized (c) {
        map.clear();
        table.set(map, null);                        // back to the just-constructed state
        threshold.setInt(map, 0);
        map.put(P, new HashMap<>());
      }
      epoch.incrementAndGet();                       // even: P registered
      long first = nextKey;
      for (int k = 0; k < others; k++) {             // one setSubquery-like call per other task
        long id = nextKey++;
        synchronized (c) {
          if (!map.containsKey(id)) map.put(id, new HashMap<>());
          map.get(id).put(315L, "x");
        }
      }
      for (long id = first; id < nextKey; id++) {    // removeSubquery-like calls
        synchronized (c) {
          HashMap<Long, Object> in = map.get(id);
          in.remove(315L);
          if (in.isEmpty()) map.remove(id);
        }
      }
    }
    stop.set(true);
    for (Thread t : ts) t.join();
    System.out.printf("mode=%s readers=%d others=%d rounds=%d done=%d seconds=%.2f found=%d notFound=%d other=%d discarded=%d%n",
        a[0], readers, others, rounds, done, (System.nanoTime() - t0) / 1e9, found.sum(), notFound.sum(), other.sum(), discarded.sum());
  }
}
