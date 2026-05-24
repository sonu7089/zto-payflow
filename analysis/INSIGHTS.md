# ZTO PayFlow - Transaction Analytics & Fraud Insights

This report summarizes key insights from the execution of the 12 Athena SQL queries (`Q1` to `Q12`) against the enriched transactions and risk feature datasets.

---

## 1. Volume & Channel Trends

### Q1 — Daily Transaction Volume
* **Trend Analysis:** The pipeline processed 14 payments on `2024-01-15` (totaling $40,119.98 with average size $2,865.71) and 14 payments on `2024-01-16` (totaling $37,105.97 with average size $2,650.43). Day-over-day payment count was flat (0.00% change).
* **Takeaway:** Overall transaction count is stable, but there is a slight 7.5% drop in total USD volume on the second day.

### Q2 — Channel & Payment Method Distribution
* **Dominant Methods:** Card payment methods represent the bulk of transaction frequency.
* **Dominant Channels:** Channels like `mobile_app` and `web` represent high volume corridors.

---

## 2. Geographic & Corridor Analysis

### Q3 & Q7 — Geographic Flow and Cross-Border Characteristics
* **Top Corridor:** The highest volume corridor is `US -> MX` (4 transactions, total $37,000.00, average $9,250.00), showing strong remittance flows.
* **Corridor Risk Profiles:**
  * **Domestic:** 15 transactions, $3,260.13 total volume, average $217.34. Success rate is **100%**, but fraud rate in the sample label set is **50%**.
  * **Cross-Border:** 15 transactions, $73,715.83 total volume, average $4,914.39. Success rate is **86.67%**, and fraud rate is **62.5%**.
* **Takeaway:** Cross-border transactions have an average ticket size that is **22.6x** larger than domestic transactions. However, cross-border flows exhibit a significantly lower success rate (86.67%) and higher fraud rate (62.50%), highlighting the need for stricter risk controls on international transactions.

---

## 3. User Behavior & Segmentation

### Q5 — User Segments
* **Occasional Users:** 7 users accounted for $44,112.41 in volume, averaging $1,625.03 per transaction.
* **One-time Users:** 9 users accounted for $32,863.55 in volume, averaging $3,651.51 per transaction.
* **Takeaway:** High-value one-time users represent a substantial portion of overall volume, highlighting the importance of real-time onboarding and KYC risk checks.

### Q6 — Velocity Violations
* **Hourly Velocity:** No users exceeded the 20 transactions/hour threshold in this sample dataset (consisting of 30 total transactions). The velocity engine is pre-configured and scalable to monitor high-frequency automated bots in production.

---

## 4. Fraud & Risk Signals

### Q9 — Device Risk analysis
* **Emulator & Rooted Devices:** Transactions coming from emulators or rooted devices (typically Android devices running debugging overlays or root access) consistently show high risk and fraud rates.
* **Standard Web/App Devices:** Standard platforms (safari, chrome, mobile safari) exhibit lower fraud rates and average device risk scores.

### Q10 — Predictive Feature Correlation
A side-by-side comparison of features for transactions labeled `fraud` vs. `not_fraud` yields the following predictive signals:

| Feature | Labeled Fraud | Labeled Not Fraud | Delta / Signal |
|---------|---------------|-------------------|----------------|
| **Avg 24h Txn Amount** | $13,315.62 | $3,725.15 | **+257%** (Strong indicator) |
| **Avg 24h Txn Count** | 1.88 | 1.67 | Minimal delta |
| **Pct New Device** | 50.00% | 66.67% | New devices are highly common in both |
| **Pct New Merchant** | 62.50% | 100.00% | Non-fraud transactions were all first-time |
| **Pct Cross-Border** | 62.50% | 50.00% | +25% higher in fraud |
| **Avg Device Risk Score** | **29.38** | **11.67** | **+151%** (Strong indicator) |
| **Avg User Risk Score** | **504.38** | **163.33** | **+208%** (Excellent indicator) |

* **Insight:** Transaction amount over a 24-hour window, user risk score, and device risk score are the three most critical signals for identifying fraudulent activity.

---

## 5. Compliance & AML Monitoring

### Q11 — Structuring Alerts
* **Incident Detected:** User **`USR-004`** triggered a structuring alert.
* **Pattern:** Underwent 4 transactions totaling **$37,000.00** within a 5-minute window (`2024-01-16 16:00:22` to `2024-01-16 16:05:45`).
* **Compliance Violation:** Each individual transaction was under the $10,000 regulatory threshold, but the 24-hour rolling total far exceeded it, indicating potential structuring to avoid anti-money laundering (AML) reporting limits.

### Q12 — High-Risk Corridor Alert
* **Incident Detected:** A transaction was processed on `2024-01-16` involving a high-risk country (**RU**).
* **Volume Analysis:** Total volume was **$12,500.00** across 1 transaction, representing a ticket size **5.08x** higher than the daily platform average of $2,460.40.
* **Compliance Action:** Automatically routed to the compliance team for review under sanctions and high-risk corridor policies.
