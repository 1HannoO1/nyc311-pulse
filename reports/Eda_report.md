# NYC 311 Pulse: 2025 Analysis Report

## Overview

This report analyzes 3,655,759 NYC 311 service requests from January 1 to December 31, 2025. The data was stored on HDFS, cleaned and split with PySpark, and analyzed with pandas and matplotlib. The main findings are organized around the five questions in the project README.

![2025 Dashboard](dashboard_2025.png)

## 1. What Are New Yorkers Reporting Most?

- **Top complaint types:** Illegal Parking (577,257), Noise - Residential (463,349), and HEAT/HOT WATER (315,948) are the three largest categories. Noise - Street/Sidewalk (173,049) and Blocked Driveway (172,723) follow.
- **Top agencies:** NYPD handles 47.0% of all requests (1,717,594), followed by HPD at 21.2% (774,590).
- **Borough volume:** Brooklyn has the most requests (1,078,420, 29.5%), then Queens (878,290), the Bronx (836,872), Manhattan (725,221), and Staten Island (134,348).

## 2. Where Are the Hotspots?

- **Precincts:** Precinct 47 in the Bronx has the most requests (199,501). Of the top 10 precincts, 4 are in the Bronx, 4 in Queens, and 2 in Brooklyn. None are in Manhattan or Staten Island.
- **ZIP codes:** ZIP 10466 (Bronx) has 154,503 requests, about 2.8 times the next ZIP (11226, 54,395).
- **ZIP 10466 is driven by one address:** 88.8% of its requests come from NYPD, and 82.3% are residential noise complaints. The address 655 East 230 Street alone accounts for 115,691 requests, almost all of them residential noise complaints (115,363 of the ZIP's noise complaints, about 91%). Its activity is concentrated in early January: 4,981 requests on January 5 alone, across 202 active days. This looks like a persistent local source or repeated reporting from one location, not general neighborhood demand. The data alone cannot tell which.
- **Map:** The scatter plot of 200,000 sampled points shows all five boroughs clearly. The map shows request density, which partly reflects population, not complaint rates per resident.

![NYC 311 map](map_2025.png)

## 3. How Do Requests Shift Over Time?

- **Monthly:** January is the peak (348,241), followed by October (336,697) and December (332,156). February is the lowest month (255,420).
- **Weekday:** Monday is the busiest day (547,378). Saturday and Sunday are the quietest (about 484,000 each), a difference of roughly 13%.
- **Hourly:** Requests rise from 7 AM and peak between 9 and 11 AM. There is a secondary bump around 10 PM. The lowest point is 4 AM (44,614).
- **Midnight spike (hour 0):** Hour 0 has 130,719 requests, about 43,000 more than hour 1. Its channel mix matches hour 1, so the channel does not explain the spike. NYPD accounts for 73.8% of hour-0 requests, compared with 47% citywide. About 63% of those NYPD requests are noise complaints.
- **Not driven by one address:** 655 East 230 Street accounts for only 5.5% of NYPD hour-0 requests, so the single-address concentration does not explain the spike.
- **Spread across the year:** NYPD recorded hour-0 requests on all 365 days of 2025, with a median of 215 per day. The spike is therefore not caused by a few bulk uploads. The highest days (July 5, April 20, and January 1) fall near holidays. This suggests real overnight demand, but it is an interpretation, not a verified cause.
- **Exact timestamps:** Only 2,024 hour-0 rows have a timestamp of exactly 00:00:00, so a default-timestamp issue cannot explain the whole spike.

## 4. How Well Do City Agencies Respond?

Resolution time is the difference between `closed_date` and `created_date`, using only requests that have a `closed_date` (3,600,611 rows). Medians are used because the distribution has a long tail.

- **Overall:** The median is 6.63 hours and the mean is 241.63 hours. The maximum is about 16,727 hours.
- **By agency (median, top 10 by volume):**
  - NYPD: 1.26 hours
  - DHS: 8.06 hours
  - DEP: 21.58 hours
  - DOHMH: 24.15 hours
  - DSNY: 32.73 hours
  - DOT: 46.36 hours
  - HPD: 79.19 hours
  - DOB: 287.07 hours
  - DPR: 215.72 hours
  - TLC: 1,682.26 hours (about 70 days)
- **By borough (median, all agencies):** Queens is fastest (4.05 hours), then Brooklyn (6.11), the Bronx (9.30), and Manhattan (9.96). Staten Island is slowest (15.25).

### Borough comparison within the same agency

| Agency | Fastest borough (median) | Slowest borough (median) | Gap |
|---|---|---|---|
| HPD | Bronx (73.48h) | Staten Island (97.26h) | ~32% |
| DSNY | Manhattan (18.36h) | Staten Island (47.76h) | ~160% |
| DOT | Manhattan (40.45h) | Bronx (65.11h) | ~61% |

- Within each agency, the gap between boroughs is smaller than the citywide gap, and the ranking changes. Queens, the fastest borough citywide, is not the fastest in any of these three agencies.
- This suggests that part of the citywide borough difference comes from agency mix. Complaint-type mix within each agency has not been checked yet, so the remaining gaps should be treated as unexplained, not as proof of unequal service.

**Limitations:**
- Agencies handle very different types of requests, so their medians are not directly comparable. The NYPD figure may reflect the complaint types it receives or how it records closures. We have not verified the cause.
- Staten Island has smaller samples within each agency, so its gaps need more caution.
- Open requests are excluded from these medians, which may understate real delays.

## 5. Specialized Trends (Domain Datasets)

All rows in the six domain datasets match rows in the main dataset (100%).

- **Taxi / For-Hire (36,225 rows):** Mostly For Hire Vehicle Complaint (18,258) and Taxi Complaint (9,593). Manhattan has the most (786), followed by Queens (650).
- **Bridges and highways (18,970 rows):** The `bridge_highway_name` field mixes subway lines (F, 1, A, D, 6) with roads (Belt Pkwy, FDR Dr, BQE/Gowanus Expwy). The top complaints are Homeless Person Assistance, Highway Condition, and Encampment, so this domain is about street-level issues near transit and roads, not bridge defects.
- **Parks (16,878 rows):** Noise - Park (8,281) and Maintenance or Facility (7,249) dominate. Marcus Garvey Park has the most complaints (1,708), well above Central Park (405). The reason is not verified.
- **Vehicles (157,996 rows):** Abandoned Vehicle (67,897), Illegal Parking (46,003), and Noise - Vehicle (43,218). Cars make up about 63% of rows.
- **DSNY derelict vehicles (11,783 rows):** All rows come from DSNY Garage facilities.
- **DSNY graffiti SLA (16,420 rows with both dates):** The median closure is about 330 hours before the due date, but 43.25% of requests closed after their due date. The SLA is met for about 57% of cases, which means a large share still misses it.

## Data Quality

| Check | Rows | % of total |
|---|---:|---:|
| Status = Closed, but closed_date empty | 6,101 | 0.17% |
| Status not Closed, but closed_date present | 2,721 | 0.07% |
| Hour 0 with exact 00:00:00 timestamp | 2,024 | 0.06% |
| Rows without coordinates | 50,160 | 1.37% |
| Rows without incident_zip | 29,875 | 0.82% |
| Rows without police_precinct | 60,676 | 1.66% |
| Rows without BBL | 385,056 | 10.53% |
| Negative resolution time | 0 | 0.00% |

Status conflicts are small (about 0.24% combined) and do not change the main findings. BBL is missing for over 10% of rows, so any analysis that joins to property data will lose them.

## Limitations

- Some findings are interpretations (for example, the holiday link to the midnight spike) and need verification with other data sources.
- The borough comparison citywide is not controlled for agency mix. The within-agency comparison narrows the gap but does not remove complaint-type effects.
- The map and density views show request volume, not complaints per capita.
- Resolution medians exclude open requests.

## Next Steps

- Control the borough comparison for complaint type within each agency (for example, HPD heat complaints vs. other HPD complaints).
- Investigate the early-January burst at 655 East 230 Street.
- Check whether the NYPD midnight spike appears in 2024 data for the same dates.
- Verify the bridge/highway domain's naming against the official NYC Open Data dictionary.