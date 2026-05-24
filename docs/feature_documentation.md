# ZTO PayFlow - Fraud Feature Documentation

This document describes the 21 fraud and risk features computed in Stage 4 of the PayFlow transaction processing pipeline.

---

## 1. Velocity Features

### Rolling Transaction Count Features
Calculates the number of transactions processed for a user over specific rolling historical time windows.
* **`txn_count_1h`**: Rolling transaction count over the past 1 hour (3,600 seconds). Range: $[1, \infty)$.
* **`txn_count_24h`**: Rolling transaction count over the past 24 hours (86,400 seconds). Range: $[1, \infty)$.
* **`txn_count_7d`**: Rolling transaction count over the past 7 days (604,800 seconds). Range: $[1, \infty)$.
* **`txn_count_30d`**: Rolling transaction count over the past 30 days (2,592,000 seconds). Range: $[1, \infty)$.
* **Calculation:** PySpark Window function partitioned by `user_id`, ordered by `txn_timestamp` using `RANGE` bounds.

### Rolling Transaction Amount Features
Calculates the cumulative USD amount transacted by a user over specific rolling historical time windows.
* **`txn_amount_1h`**: Cumulative USD transaction amount over the past 1 hour. Range: $\ge 0$.
* **`txn_amount_24h`**: Cumulative USD transaction amount over the past 24 hours. Range: $\ge 0$.
* **`txn_amount_7d`**: Cumulative USD transaction amount over the past 7 days. Range: $\ge 0$.
* **`txn_amount_30d`**: Cumulative USD transaction amount over the past 30 days. Range: $\ge 0$.

### Rolling Unique Merchant Features
Tracks the number of unique merchant destinations transacted with by the user.
* **`unique_merchants_1h`**: Count of unique merchants in the past 1 hour. Range: $[1, \infty)$.
* **`unique_merchants_24h`**: Count of unique merchants in the past 24 hours. Range: $[1, \infty)$.
* **`unique_merchants_7d`**: Count of unique merchants in the past 7 days. Range: $[1, \infty)$.
* **`unique_merchants_30d`**: Count of unique merchants in the past 30 days. Range: $[1, \infty)$.
* **Calculation:** Uses PySpark's Window function combined with array structures and size operations to count distinct occurrences.

---

## 2. Behavioral Features

### `time_since_last_txn`
* **Formula:** $txn\_timestamp - prev\_txn\_timestamp$ (in seconds).
* **Description:** Represents the elapsed time in seconds since the user's previous transaction.
* **Interpretation:** Extremely low values (< 60 seconds) indicate potential robotic automated script behavior or card testing. Null for a user's first transaction.

### `amount_vs_avg_30d`
* **Formula:** $\frac{amount\_usd}{avg\_amount\_30d}$
* **Description:** Ratio of the current transaction's USD value to the user's average transaction size over the past 30 days.
* **Interpretation:** High values ($> 5.0$) indicate a significant deviation from typical user behavior (potential account takeover or card theft). Null if there are no prior transactions in the 30-day window.

### `velocity_ratio_1h_24h`
* **Formula:** $\frac{txn\_count\_1h}{txn\_count\_24h}$
* **Description:** Ratio of 1-hour transaction frequency to 24-hour transaction frequency.
* **Interpretation:** A high ratio close to $1.0$ for users with high frequency indicates sudden bursts of activity, which is a classic fraud pattern.

---

## 3. Risk & Profile Features

### `device_risk_score`
* **Source:** Derived from the devices database.
* **Interpretation:** Reflects the security reputation of the device (IP geodistance, OS anomalies, known fraudulent hardware IDs). Range: $[0, 100]$.

### `user_risk_score`
* **Source:** Derived from the users database.
* **Interpretation:** Historical risk profile of the user (KYC verification status, past disputes, login security). Range: $[0, 1000]$.

### `is_emulator` & `is_rooted`
* **Source:** Devices database.
* **Interpretation:** Binary indicators of root privileges or emulation. Rooted/emulated devices represent high risk for payment app operations.

### `is_new_device`
* **Formula:** $1$ if device has never been seen for the user, $0$ otherwise.
* **Calculation:** Evaluates the history of `device_id` per `user_id` using a window function.

### `is_new_merchant`
* **Formula:** $1$ if merchant has never been transacted with by the user, $0$ otherwise.
* **Calculation:** Evaluates the history of `merchant_id` per `user_id`.

### `cross_border_flag`
* **Formula:** $1$ if `source_country` != `dest_country`, else $0$.
* **Interpretation:** Flagging international transactions, which are statistically associated with a higher fraud profile.
