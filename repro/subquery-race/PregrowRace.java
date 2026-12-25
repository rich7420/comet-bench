import java.util.*;
import java.util.concurrent.atomic.*;

// Same pattern as CometScalarSubquery: static HashMap<Long, HashMap<Long,Object>>, writes under the
// class lock, getSubquery reads with no lock. Plan P is registered, then `others` plans are
// registered while readers look P up. mode fresh: each round starts from a new HashMap (table not
// allocated), like a new JVM. mode pregrow: the map once had 8192 keys put and removed; clear()
// keeps the table, so later puts never resize. Reads overlapping a reset are discarded (seqlock).
// args: mode readers others rounds
public class PregrowRace {
  static HashMap<Long, HashMap<Long, Object>> map = new HashMap<>();
  static final Object LOCK = PregrowRace.class;
  static Object get(long plan, long sub) {
    HashMap<Long, Object> m = map.get(plan);
    if (m == null) throw new RuntimeException("not found for plan");
    return m.get(sub);
  }
  public static void main(String[] a) throws Exception {
    String mode = a[0];
    int readers = Integer.parseInt(a[1]), others = Integer.parseInt(a[2]), rounds = Integer.parseInt(a[3]);
    final long P = 354L;
    if (mode.equals("pregrow") || mode.equals("static_pregrow")) synchronized (LOCK) {
      for (long k = 0; k < 8192; k++) map.put(-1 - k, new HashMap<>());
      for (long k = 0; k < 8192; k++) map.remove(-1 - k);
    }
    if (mode.startsWith("static")) synchronized (LOCK) {
      HashMap<Long, Object> inner = new HashMap<>(); inner.put(315L, "v"); inner.put(312L, "v");
      map.put(P, inner);
    }
    AtomicLong epoch = new AtomicLong();
    AtomicBoolean stop = new AtomicBoolean();
    LongAdder found = new LongAdder(), miss = new LongAdder(), disc = new LongAdder();
    List<Thread> ts = new ArrayList<>();
    for (int r = 0; r < readers; r++) {
      Thread t = new Thread(() -> {
        while (!stop.get()) {
          long e1 = epoch.get();
          if ((e1 & 1) == 1) continue;
          boolean ok;
          try { get(P, 315L); ok = true; } catch (RuntimeException e) { ok = false; }
          java.lang.invoke.VarHandle.loadLoadFence();
          if (epoch.get() != e1) { disc.increment(); continue; }
          if (ok) found.increment(); else miss.increment();
        }
      });
      t.start(); ts.add(t);
    }
    long t0 = System.nanoTime(), next = 1_000_000;
    for (int round = 0; round < rounds; round++) {
      if (mode.startsWith("static")) {
        for (int i = 0; i < others; i++) synchronized (LOCK) { map.put(next++, new HashMap<>()); }
        synchronized (LOCK) { for (long k = next - others; k < next; k++) map.remove(k); }
        continue;
      }
      epoch.incrementAndGet();
      java.lang.invoke.VarHandle.fullFence();
      synchronized (LOCK) {
        if (mode.equals("fresh")) map = new HashMap<>(); else map.clear();
        HashMap<Long, Object> inner = new HashMap<>(); inner.put(315L, "v"); inner.put(312L, "v");
        map.put(P, inner);
      }
      java.lang.invoke.VarHandle.fullFence();
      epoch.incrementAndGet();
      for (int i = 0; i < others; i++) synchronized (LOCK) { map.put(next++, new HashMap<>()); }
      synchronized (LOCK) { for (long k = next - others; k < next; k++) map.remove(k); }
    }
    stop.set(true);
    for (Thread t : ts) t.join();
    System.out.printf("mode=%s readers=%d others=%d rounds=%d seconds=%.2f found=%d miss=%d discarded=%d%n",
        mode, readers, others, rounds, (System.nanoTime() - t0) / 1e9, found.sum(), miss.sum(), disc.sum());
  }
}
