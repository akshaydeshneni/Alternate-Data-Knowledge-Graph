# Semiconductor industry-insights cookbook

Eight Cypher queries the graph is built to answer. Every query is scoped via the `:SemiconductorCompany` label so results stay focused on the universe.

---

## Q1. Foundry concentration risk

Which fabless designers depend disproportionately on a single foundry?

```cypher
MATCH (designer:SemiconductorCompany {segment:'Designer'})
      -[:SUPPLIES_TO|OPERATES*1..2]->(facility:Facility)
      <-[:OPERATES]-(foundry:SemiconductorCompany {segment:'Foundry'})
WITH designer, foundry, count(distinct facility) AS facilities
WITH designer,
     sum(facilities) AS totalEdges,
     collect({foundry: foundry.legalName, facilities: facilities}) AS exposures
RETURN designer.legalName,
       totalEdges,
       [e IN exposures WHERE e.facilities * 1.0 / totalEdges > 0.5 | e.foundry] AS singleFoundryDeps
ORDER BY size(singleFoundryDeps) DESC, totalEdges DESC
LIMIT 25;
```

---

## Q2. Capex-cycle leading indicator (insider buying at equipment makers)

Equipment-maker insider activity tends to lead order-book turns. Pair it with sentiment.

```cypher
MATCH (e:SemiconductorCompany {segment:'Equipment'})<-[:OF_ISSUER]-(t:InsiderTransaction)
WHERE t.transactionDate >= date() - duration({days:60})
  AND t.acquiredDisposed = 'A'
WITH e, sum(t.transactionShares) AS netBought, count(t) AS txCount
WHERE netBought > 25000
OPTIONAL MATCH (s:SentimentSignal)-[:ABOUT]->(e)
  WHERE s.asOfDate >= date() - duration({days:60})
WITH e, netBought, txCount, avg(s.tone) AS avgTone, count(s) AS toneObservations
RETURN e.legalName, e.subsegment,
       netBought, txCount,
       round(avgTone, 2) AS avgTone, toneObservations
ORDER BY netBought DESC
LIMIT 20;
```

---

## Q3. 13F rotation into vs out of semis (QoQ)

Net dollar flow across the universe by holder; flags rotation ≥ 25%.

```cypher
WITH date('2025-12-31') AS qEnd, date('2025-09-30') AS qPrev
MATCH (holder:LegalEntity)-[h:HOLDS]->(target:SemiconductorCompany)
WHERE h.asOfDate = qEnd
WITH holder, target, h.shares AS endShares, h.marketValue AS endValue, qEnd, qPrev
OPTIONAL MATCH (holder)-[hPrev:HOLDS]->(target)
  WHERE hPrev.asOfDate = qPrev
WITH holder, target,
     endShares, endValue,
     coalesce(hPrev.shares, 0) AS startShares,
     coalesce(hPrev.marketValue, 0) AS startValue
WITH holder,
     sum(endValue - startValue) AS netFlowUSD,
     sum(case when endShares - startShares > startShares * 0.25 then 1 else 0 end) AS bigBuys,
     sum(case when startShares - endShares > startShares * 0.25 then 1 else 0 end) AS bigSells
RETURN holder.legalName,
       round(netFlowUSD, 0) AS netFlowUSD,
       bigBuys, bigSells
ORDER BY abs(netFlowUSD) DESC
LIMIT 20;
```

---

## Q4. CHIPS Act award beneficiaries (with parent rollup)

Federal contract dollars flowing into the semi NAICS codes, rolled up to ultimate parent via GLEIF L2.

```cypher
MATCH (c:ContractAward)-[:AWARDED_TO]->(recipient:LegalEntity)
WHERE c.naics IN ['334413','333242','334412']
  AND c.periodOfPerformanceStart >= date('2024-01-01')
OPTIONAL MATCH (recipient)-[:HAS_PARENT*1..3]->(ultimate:LegalEntity)
WITH coalesce(ultimate, recipient) AS company,
     sum(c.totalObligated) AS totalAwards, count(c) AS awardCount
WHERE company:SemiconductorCompany
RETURN company.legalName, company.segment, company.subsegment,
       totalAwards, awardCount
ORDER BY totalAwards DESC
LIMIT 25;
```

---

## Q5. 8-K-driven sentiment shocks (export-control / sanctions)

Sharp tone deltas in the 7 days post-8-K vs. the 7 days prior.

```cypher
MATCH (f:CurrentReport)-[:FILED_BY]->(e:SemiconductorCompany)
WHERE f.filedDate >= date() - duration({days:90})
MATCH (sPost:SentimentSignal)-[:ABOUT]->(e)
  WHERE sPost.asOfDate > f.filedDate
    AND sPost.asOfDate <= f.filedDate + duration({days:7})
WITH f, e, avg(sPost.tone) AS postTone
MATCH (sPre:SentimentSignal)-[:ABOUT]->(e)
  WHERE sPre.asOfDate < f.filedDate
    AND sPre.asOfDate >= f.filedDate - duration({days:7})
WITH f, e, postTone, avg(sPre.tone) AS preTone
WITH f, e, preTone, postTone, postTone - preTone AS toneShift
WHERE abs(toneShift) > 3.0
RETURN e.legalName, f.filedDate,
       round(preTone, 2) AS preTone, round(postTone, 2) AS postTone,
       round(toneShift, 2) AS toneShift
ORDER BY abs(toneShift) DESC
LIMIT 20;
```

---

## Q6. Taiwan supply-chain exposure (2-hop)

Who relies on Taiwan-based facilities one or two hops away?

```cypher
MATCH (taiwan:Facility {country:'TW'})<-[:OPERATES]-(supplier:LegalEntity)
MATCH (supplier)-[:SUPPLIES_TO|OPERATES*1..2]-(buyer:SemiconductorCompany)
WHERE buyer <> supplier
RETURN buyer.legalName, buyer.segment,
       count(distinct supplier) AS suppliersExposed,
       count(distinct taiwan)   AS facilitiesExposed
ORDER BY suppliersExposed DESC
LIMIT 30;
```

---

## Q7. Equipment-supplier dependency map

Which equipment makers feed which fabs the most?

```cypher
MATCH (eq:SemiconductorCompany {segment:'Equipment'})-[:OPERATES]->(fac:Facility)
      <-[:OPERATES]-(fab:SemiconductorCompany)
WHERE fab.segment IN ['Foundry','IDM']
WITH eq, fab, count(fac) AS sharedFacilities
WHERE sharedFacilities > 0
RETURN eq.legalName  AS equipmentMaker,
       fab.legalName AS fab,
       sharedFacilities
ORDER BY sharedFacilities DESC
LIMIT 50;
```

---

## Q8. Insider-buying-and-sentiment composite signal (rolling 30d)

The headline "buy signal" leaderboard.

```cypher
MATCH (e:SemiconductorCompany)<-[:OF_ISSUER]-(t:InsiderTransaction)
WHERE t.transactionDate >= date() - duration({days:30})
  AND t.acquiredDisposed = 'A'
WITH e, sum(t.transactionShares) AS netBought, count(t) AS txCount
MATCH (s:SentimentSignal)-[:ABOUT]->(e)
WHERE s.asOfDate >= date() - duration({days:30})
WITH e, netBought, txCount, avg(s.tone) AS avgTone, count(s) AS toneObs
WHERE toneObs >= 3
WITH e, netBought, txCount, avgTone,
     (netBought / 1000.0) + (avgTone * 100) AS compositeScore
RETURN e.legalName, e.segment, e.subsegment,
       netBought, txCount, round(avgTone, 2) AS avgTone,
       round(compositeScore, 0) AS compositeScore
ORDER BY compositeScore DESC
LIMIT 25;
```
