select count(*) c, count(l.k) lk, count(r.k) rk, sum(l.v) s, sum(r.q_most) q from lake.synth.l l full outer join lake.synth.r r on l.k = r.k and r.q_half < l.qty
