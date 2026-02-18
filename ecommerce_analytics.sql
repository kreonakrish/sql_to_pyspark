/*
================================================================================
FILE        : ecommerce_analytics.sql
DATABASE    : SQL Server 2019+
DESCRIPTION : Customer 360 Analytics Report for RetailCorp
              Combines customer behaviour, product performance, regional sales,
              churn risk, promotion effectiveness and inventory health into a
              single unified analytical output.

CTES (17 total):
  01. raw_orders               - Base order data with date/status filters
  02. raw_customers             - Customer master with derived attributes
  03. raw_products              - Product catalogue with category hierarchy
  04. raw_inventory             - Latest inventory snapshot per SKU
  05. raw_promotions            - Promotion / coupon master
  06. raw_returns               - Return transactions linked to orders
  07. customer_order_history    - Per-customer order aggregates
  08. customer_lifetime_value   - CLV scoring with recency weighting
  09. product_sales_metrics     - Per-product revenue and volume metrics
  10. category_performance      - Category-level rollup with rankings
  11. customer_rfm_scores       - Recency / Frequency / Monetary raw scores
  12. customer_segments         - Segment labels derived from RFM quintiles
  13. regional_sales_summary    - Regional revenue with period-over-period delta
  14. daily_revenue_trends      - Daily revenue with 7-day and 30-day MAs
  15. churn_risk_indicators     - Behavioural churn scoring per customer
  16. promotion_effectiveness   - Promo ROI and incremental revenue
  17. inventory_health          - Stock health score and reorder alerts

FINAL SELECT merges all CTEs into a Customer 360 row per customer.

AUTHOR      : Data Engineering Team
CREATED     : 2024-01-15
LAST UPDATED: 2024-11-01
================================================================================
*/

-- ============================================================
-- SESSION / QUERY HINTS
-- ============================================================
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;  -- Dirty reads acceptable for analytics

-- ============================================================
-- PARAMETERS  (replace with your application parameters)
-- ============================================================
DECLARE @ReportStartDate    DATE         = '2023-01-01';
DECLARE @ReportEndDate      DATE         = '2023-12-31';
DECLARE @PriorYearStart     DATE         = '2022-01-01';
DECLARE @PriorYearEnd       DATE         = '2022-12-31';
DECLARE @ChurnWindowDays    INT          = 90;       -- days of inactivity = churn risk
DECLARE @HighValueThreshold DECIMAL(18,2) = 5000.00; -- CLV threshold for high-value tier
DECLARE @LowStockThreshold  INT          = 50;       -- units below which stock is "low"
DECLARE @RegionFilter       VARCHAR(100) = NULL;     -- NULL = all regions

/*
================================================================================
  CTE 01: raw_orders
  PURPOSE : Pull all orders within the reporting window. Apply basic data
            quality filters. Derive useful order-level flags and date parts.
            This CTE is the primary fact table reference for all downstream
            order-related CTEs.
================================================================================
*/
WITH raw_orders AS (
    SELECT
        o.order_id,
        o.customer_id,
        o.order_date,
        o.shipped_date,
        o.delivered_date,
        o.order_status,                          -- PENDING, PROCESSING, SHIPPED, DELIVERED, CANCELLED
        o.payment_method,                        -- CREDIT_CARD, DEBIT_CARD, PAYPAL, BANK_TRANSFER, WALLET
        o.payment_status,
        o.shipping_address_id,
        o.billing_address_id,
        o.promotion_id,                          -- nullable FK to promotions
        o.channel,                               -- WEB, MOBILE_APP, IN_STORE, MARKETPLACE
        o.device_type,                           -- DESKTOP, MOBILE, TABLET, POS
        o.sales_rep_id,                          -- nullable; only for in-store/B2B
        o.currency_code,
        o.exchange_rate_to_usd,

        -- Monetary fields — always work in USD for comparability
        CAST(o.subtotal_amount   * o.exchange_rate_to_usd AS DECIMAL(18,2)) AS subtotal_usd,
        CAST(o.discount_amount   * o.exchange_rate_to_usd AS DECIMAL(18,2)) AS discount_usd,
        CAST(o.tax_amount        * o.exchange_rate_to_usd AS DECIMAL(18,2)) AS tax_usd,
        CAST(o.shipping_amount   * o.exchange_rate_to_usd AS DECIMAL(18,2)) AS shipping_usd,
        CAST(o.total_amount      * o.exchange_rate_to_usd AS DECIMAL(18,2)) AS total_usd,
        CAST(o.refunded_amount   * o.exchange_rate_to_usd AS DECIMAL(18,2)) AS refunded_usd,

        -- Net revenue = total - refund - discount
        CAST(
            (o.total_amount - ISNULL(o.refunded_amount, 0) - ISNULL(o.discount_amount, 0))
            * o.exchange_rate_to_usd
        AS DECIMAL(18,2)) AS net_revenue_usd,

        -- Derived flags
        CASE WHEN o.order_status = 'CANCELLED'  THEN 1 ELSE 0 END AS is_cancelled,
        CASE WHEN o.order_status = 'DELIVERED'  THEN 1 ELSE 0 END AS is_delivered,
        CASE WHEN o.refunded_amount > 0          THEN 1 ELSE 0 END AS has_refund,
        CASE WHEN o.promotion_id IS NOT NULL      THEN 1 ELSE 0 END AS used_promotion,
        CASE WHEN o.channel = 'MOBILE_APP'        THEN 1 ELSE 0 END AS is_mobile_order,
        CASE
            WHEN DATEDIFF(DAY, o.order_date, o.delivered_date) <= 2  THEN 'EXPRESS'
            WHEN DATEDIFF(DAY, o.order_date, o.delivered_date) <= 5  THEN 'STANDARD'
            WHEN DATEDIFF(DAY, o.order_date, o.delivered_date) <= 10 THEN 'SLOW'
            WHEN o.delivered_date IS NULL                             THEN 'UNDELIVERED'
            ELSE 'OVERDUE'
        END AS delivery_speed_band,

        -- Date parts for partitioning / grouping
        YEAR(o.order_date)                                    AS order_year,
        MONTH(o.order_date)                                   AS order_month,
        DATEPART(QUARTER, o.order_date)                       AS order_quarter,
        DATEPART(WEEK, o.order_date)                          AS order_week,
        DATENAME(WEEKDAY, o.order_date)                       AS order_day_name,
        CASE WHEN DATENAME(WEEKDAY, o.order_date)
                  IN ('Saturday','Sunday') THEN 1 ELSE 0 END  AS is_weekend_order,
        CAST(o.order_date AS DATE)                            AS order_date_only,

        -- Order sequence per customer (for first-order / repeat detection)
        ROW_NUMBER() OVER (
            PARTITION BY o.customer_id
            ORDER BY o.order_date ASC, o.order_id ASC
        ) AS customer_order_sequence,

        -- Gap in days since previous order by same customer
        DATEDIFF(DAY,
            LAG(o.order_date) OVER (
                PARTITION BY o.customer_id
                ORDER BY o.order_date ASC, o.order_id ASC
            ),
            o.order_date
        ) AS days_since_previous_order,

        -- Running total of spend for this customer up to and including this order
        SUM(CAST(o.total_amount * o.exchange_rate_to_usd AS DECIMAL(18,2)))
        OVER (
            PARTITION BY o.customer_id
            ORDER BY o.order_date ASC, o.order_id ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS customer_running_total_usd,

        -- Order value rank within the customer's history (1 = highest value)
        RANK() OVER (
            PARTITION BY o.customer_id
            ORDER BY CAST(o.total_amount * o.exchange_rate_to_usd AS DECIMAL(18,2)) DESC
        ) AS order_value_rank_within_customer

    FROM
        dbo.orders AS o

        -- Bring in order line item count via sub-select for filtering
        INNER JOIN (
            SELECT  order_id,
                    COUNT(*)            AS line_item_count,
                    SUM(quantity)       AS total_units,
                    COUNT(DISTINCT product_id) AS distinct_products
            FROM    dbo.order_line_items
            WHERE   is_void = 0
            GROUP BY order_id
        ) AS oli ON oli.order_id = o.order_id

    WHERE
        -- Date range
        o.order_date >= @ReportStartDate
        AND o.order_date <  DATEADD(DAY, 1, @ReportEndDate)

        -- Exclude test / internal orders
        AND o.is_test_order = 0
        AND o.is_internal_order = 0

        -- Must have at least one valid line item
        AND oli.line_item_count > 0

        -- Optionally filter by region via customer join (handled downstream)
),

/*
================================================================================
  CTE 02: raw_customers
  PURPOSE : Customer master data enriched with geographic, demographic and
            account-level attributes. Derives customer age, tenure, and
            account health flags.
================================================================================
*/
raw_customers AS (
    SELECT
        c.customer_id,
        c.external_customer_ref,               -- CRM / ERP reference
        c.first_name,
        c.last_name,
        c.full_name,
        c.email,
        c.phone_number,
        c.date_of_birth,
        c.gender,
        c.account_created_date,
        c.account_status,                      -- ACTIVE, SUSPENDED, CLOSED, PENDING_VERIFICATION
        c.customer_tier,                       -- STANDARD, SILVER, GOLD, PLATINUM
        c.is_business_account,
        c.business_name,
        c.tax_id,
        c.preferred_language,
        c.preferred_currency,
        c.marketing_opt_in,
        c.email_verified,
        c.phone_verified,
        c.loyalty_points_balance,
        c.loyalty_tier,
        c.referred_by_customer_id,
        c.acquisition_channel,                 -- ORGANIC, PAID_SEARCH, SOCIAL, REFERRAL, EMAIL, AFFILIATE
        c.acquisition_campaign_id,

        -- Geography from primary shipping address
        a.country_code,
        a.country_name,
        a.state_province,
        a.city,
        a.postal_code,
        a.region,                              -- NORTH_AMERICA, EMEA, APAC, LATAM

        -- Derived age and tenure
        CASE
            WHEN c.date_of_birth IS NOT NULL
            THEN DATEDIFF(YEAR, c.date_of_birth, GETDATE())
                 - CASE WHEN MONTH(c.date_of_birth) > MONTH(GETDATE())
                             OR (MONTH(c.date_of_birth) = MONTH(GETDATE())
                                 AND DAY(c.date_of_birth) > DAY(GETDATE()))
                        THEN 1 ELSE 0 END
            ELSE NULL
        END AS age_years,

        CASE
            WHEN c.date_of_birth IS NOT NULL
            THEN CASE
                    WHEN DATEDIFF(YEAR, c.date_of_birth, GETDATE()) < 25  THEN '18-24'
                    WHEN DATEDIFF(YEAR, c.date_of_birth, GETDATE()) < 35  THEN '25-34'
                    WHEN DATEDIFF(YEAR, c.date_of_birth, GETDATE()) < 45  THEN '35-44'
                    WHEN DATEDIFF(YEAR, c.date_of_birth, GETDATE()) < 55  THEN '45-54'
                    WHEN DATEDIFF(YEAR, c.date_of_birth, GETDATE()) < 65  THEN '55-64'
                    ELSE '65+'
                 END
            ELSE 'UNKNOWN'
        END AS age_band,

        -- Account tenure in days and bands
        DATEDIFF(DAY, c.account_created_date, GETDATE()) AS account_tenure_days,
        CASE
            WHEN DATEDIFF(DAY, c.account_created_date, GETDATE()) <=  90 THEN 'NEW'
            WHEN DATEDIFF(DAY, c.account_created_date, GETDATE()) <= 365 THEN 'DEVELOPING'
            WHEN DATEDIFF(DAY, c.account_created_date, GETDATE()) <= 730 THEN 'ESTABLISHED'
            ELSE 'LOYAL'
        END AS tenure_band,

        -- Account quality flags
        CASE WHEN c.email_verified = 1 AND c.phone_verified = 1 THEN 1 ELSE 0 END
            AS is_fully_verified,
        CASE WHEN c.account_status = 'ACTIVE' THEN 1 ELSE 0 END
            AS is_active,
        CASE WHEN c.referred_by_customer_id IS NOT NULL THEN 1 ELSE 0 END
            AS is_referred,

        -- Ranking by loyalty points within tier (used downstream)
        RANK() OVER (
            PARTITION BY c.loyalty_tier
            ORDER BY c.loyalty_points_balance DESC
        ) AS loyalty_rank_within_tier,

        -- Percentile rank of account tenure across all customers
        PERCENT_RANK() OVER (
            ORDER BY DATEDIFF(DAY, c.account_created_date, GETDATE()) ASC
        ) AS tenure_percentile_rank

    FROM
        dbo.customers AS c

        -- Primary shipping address
        LEFT JOIN dbo.addresses AS a
            ON a.customer_id   = c.customer_id
            AND a.is_primary   = 1
            AND a.address_type = 'SHIPPING'
            AND a.is_deleted   = 0

    WHERE
        c.is_deleted = 0
        AND c.is_test_account = 0
        AND (@RegionFilter IS NULL OR a.region = @RegionFilter)
),

/*
================================================================================
  CTE 03: raw_products
  PURPOSE : Product catalogue with three-level category hierarchy. Computes
            margin band and price tier. Joins to brand and supplier metadata.
================================================================================
*/
raw_products AS (
    SELECT
        p.product_id,
        p.sku,
        p.product_name,
        p.product_description,
        p.brand_id,
        b.brand_name,
        b.brand_tier,                          -- LUXURY, PREMIUM, MID, VALUE
        p.supplier_id,
        s.supplier_name,
        s.supplier_country,

        -- Category hierarchy (3 levels)
        p.category_id_l3,
        cl3.category_name   AS category_l3_name,
        cl3.parent_id       AS category_id_l2,
        cl2.category_name   AS category_l2_name,
        cl2.parent_id       AS category_id_l1,
        cl1.category_name   AS category_l1_name,

        -- Pricing
        p.list_price_usd,
        p.cost_price_usd,
        p.weight_kg,
        p.is_digital_product,
        p.requires_shipping,
        p.is_perishable,
        p.product_status,                      -- ACTIVE, DISCONTINUED, SEASONAL
        p.launched_date,
        p.discontinued_date,

        -- Derived margin
        CASE
            WHEN p.list_price_usd > 0
            THEN CAST(
                    (p.list_price_usd - p.cost_price_usd) / p.list_price_usd * 100
                 AS DECIMAL(10,2))
            ELSE NULL
        END AS gross_margin_pct,

        CASE
            WHEN p.list_price_usd > 0
            THEN CASE
                    WHEN (p.list_price_usd - p.cost_price_usd) / p.list_price_usd >= 0.60 THEN 'HIGH'
                    WHEN (p.list_price_usd - p.cost_price_usd) / p.list_price_usd >= 0.35 THEN 'MEDIUM'
                    WHEN (p.list_price_usd - p.cost_price_usd) / p.list_price_usd >= 0.15 THEN 'LOW'
                    ELSE 'NEGATIVE'
                 END
            ELSE 'UNKNOWN'
        END AS margin_band,

        -- Price tier
        CASE
            WHEN p.list_price_usd >= 500  THEN 'ULTRA_PREMIUM'
            WHEN p.list_price_usd >= 200  THEN 'PREMIUM'
            WHEN p.list_price_usd >= 50   THEN 'MID_RANGE'
            WHEN p.list_price_usd >= 10   THEN 'BUDGET'
            ELSE 'MICRO'
        END AS price_tier,

        -- Age of product in days
        DATEDIFF(DAY, p.launched_date, GETDATE()) AS product_age_days,

        -- Rank within category by list price
        RANK() OVER (
            PARTITION BY p.category_id_l3
            ORDER BY p.list_price_usd DESC
        ) AS price_rank_in_category

    FROM
        dbo.products AS p

        INNER JOIN dbo.brands    AS b   ON b.brand_id    = p.brand_id
        INNER JOIN dbo.suppliers AS s   ON s.supplier_id = p.supplier_id

        INNER JOIN dbo.product_categories AS cl3 ON cl3.category_id = p.category_id_l3
        LEFT  JOIN dbo.product_categories AS cl2 ON cl2.category_id = cl3.parent_id
        LEFT  JOIN dbo.product_categories AS cl1 ON cl1.category_id = cl2.parent_id

    WHERE
        p.is_deleted = 0
        AND p.product_status IN ('ACTIVE', 'DISCONTINUED', 'SEASONAL')
),

/*
================================================================================
  CTE 04: raw_inventory
  PURPOSE : Most recent inventory snapshot per SKU per warehouse.
            Flags items below reorder threshold and estimates days of stock
            remaining based on recent daily sales velocity.
================================================================================
*/
raw_inventory AS (
    SELECT
        inv.inventory_id,
        inv.product_id,
        inv.warehouse_id,
        wh.warehouse_name,
        wh.warehouse_region,
        wh.is_fulfillment_center,

        -- Stock levels
        inv.quantity_on_hand,
        inv.quantity_reserved,            -- allocated to pending orders
        inv.quantity_in_transit,          -- en route from supplier
        inv.quantity_on_hand - inv.quantity_reserved AS quantity_available,
        inv.reorder_point,
        inv.reorder_quantity,
        inv.max_stock_level,

        -- Snapshot metadata
        inv.snapshot_date,
        inv.snapshot_hour,

        -- Low stock flag
        CASE
            WHEN (inv.quantity_on_hand - inv.quantity_reserved) <= 0
            THEN 'OUT_OF_STOCK'
            WHEN (inv.quantity_on_hand - inv.quantity_reserved) <= inv.reorder_point
            THEN 'CRITICAL'
            WHEN (inv.quantity_on_hand - inv.quantity_reserved) <= @LowStockThreshold
            THEN 'LOW'
            ELSE 'ADEQUATE'
        END AS stock_status,

        -- Days of cover based on 30-day avg daily sales
        vel.avg_daily_units_sold_30d,
        CASE
            WHEN ISNULL(vel.avg_daily_units_sold_30d, 0) > 0
            THEN CAST(
                    (inv.quantity_on_hand - inv.quantity_reserved)
                    / vel.avg_daily_units_sold_30d
                 AS DECIMAL(10,1))
            ELSE NULL
        END AS days_of_cover,

        -- Row freshness rank (1 = most recent per product+warehouse)
        ROW_NUMBER() OVER (
            PARTITION BY inv.product_id, inv.warehouse_id
            ORDER BY inv.snapshot_date DESC, inv.snapshot_hour DESC
        ) AS freshness_rank

    FROM
        dbo.inventory_snapshots AS inv
        INNER JOIN dbo.warehouses AS wh ON wh.warehouse_id = inv.warehouse_id

        -- Sales velocity sub-query (30-day daily average per product per warehouse)
        LEFT JOIN (
            SELECT
                oli.product_id,
                oli.fulfillment_warehouse_id,
                CAST(SUM(oli.quantity) AS DECIMAL(18,4))
                    / NULLIF(COUNT(DISTINCT CAST(o.order_date AS DATE)), 0)
                    AS avg_daily_units_sold_30d
            FROM
                dbo.order_line_items  AS oli
                INNER JOIN dbo.orders AS o ON o.order_id = oli.order_id
            WHERE
                o.order_date >= DATEADD(DAY, -30, @ReportEndDate)
                AND o.order_date <  DATEADD(DAY,   1, @ReportEndDate)
                AND o.order_status IN ('DELIVERED', 'SHIPPED', 'PROCESSING')
                AND oli.is_void = 0
            GROUP BY
                oli.product_id,
                oli.fulfillment_warehouse_id
        ) AS vel
            ON  vel.product_id               = inv.product_id
            AND vel.fulfillment_warehouse_id  = inv.warehouse_id
),

/*
================================================================================
  CTE 05: raw_promotions
  PURPOSE : Promotion / coupon definitions with derived ROI fields.
            Includes budget tracking, usage counts and discount mechanics.
================================================================================
*/
raw_promotions AS (
    SELECT
        pr.promotion_id,
        pr.promotion_code,
        pr.promotion_name,
        pr.promotion_type,             -- PERCENTAGE, FIXED_AMOUNT, FREE_SHIPPING, BOGO, BUNDLE
        pr.discount_value,             -- percentage or fixed amount
        pr.minimum_order_value,
        pr.maximum_discount_cap,
        pr.start_date,
        pr.end_date,
        pr.budget_usd,
        pr.is_stackable,               -- can combine with other promos
        pr.applies_to,                 -- ALL, CATEGORY, PRODUCT, CUSTOMER_SEGMENT
        pr.target_customer_segment,
        pr.channel_restriction,        -- NULL = all channels

        -- Actual usage from orders in reporting window
        usage.total_orders_using_promo,
        usage.total_discount_given_usd,
        usage.total_revenue_with_promo_usd,

        -- Budget utilisation
        CASE
            WHEN pr.budget_usd > 0
            THEN CAST(usage.total_discount_given_usd / pr.budget_usd * 100 AS DECIMAL(10,2))
            ELSE NULL
        END AS budget_utilisation_pct,

        -- Average discount per order
        CASE
            WHEN usage.total_orders_using_promo > 0
            THEN CAST(
                    usage.total_discount_given_usd / usage.total_orders_using_promo
                 AS DECIMAL(18,2))
            ELSE 0
        END AS avg_discount_per_order_usd,

        -- Promotion status
        CASE
            WHEN pr.end_date < @ReportStartDate THEN 'EXPIRED'
            WHEN pr.start_date > @ReportEndDate THEN 'SCHEDULED'
            ELSE 'ACTIVE_IN_PERIOD'
        END AS promotion_period_status

    FROM
        dbo.promotions AS pr

        LEFT JOIN (
            SELECT
                o.promotion_id,
                COUNT(DISTINCT o.order_id)                        AS total_orders_using_promo,
                SUM(CAST(o.discount_amount * o.exchange_rate_to_usd AS DECIMAL(18,2)))
                                                                  AS total_discount_given_usd,
                SUM(CAST(o.total_amount    * o.exchange_rate_to_usd AS DECIMAL(18,2)))
                                                                  AS total_revenue_with_promo_usd
            FROM  dbo.orders AS o
            WHERE o.promotion_id IS NOT NULL
              AND o.order_date   >= @ReportStartDate
              AND o.order_date   <  DATEADD(DAY, 1, @ReportEndDate)
              AND o.is_test_order = 0
            GROUP BY o.promotion_id
        ) AS usage
            ON usage.promotion_id = pr.promotion_id

    WHERE
        pr.is_deleted = 0
),

/*
================================================================================
  CTE 06: raw_returns
  PURPOSE : Return transactions linked back to original orders.
            Derives reason categorisation and financial impact per return.
================================================================================
*/
raw_returns AS (
    SELECT
        rt.return_id,
        rt.order_id,
        rt.customer_id,
        rt.return_date,
        rt.return_status,              -- REQUESTED, APPROVED, RECEIVED, REFUNDED, REJECTED
        rt.return_reason_code,
        rt.return_reason_text,

        -- Categorise return reasons
        CASE
            WHEN rt.return_reason_code IN ('DEFECTIVE','DAMAGED','WRONG_ITEM')
            THEN 'MERCHANT_FAULT'
            WHEN rt.return_reason_code IN ('NOT_AS_DESCRIBED','QUALITY_ISSUE')
            THEN 'QUALITY'
            WHEN rt.return_reason_code IN ('CHANGED_MIND','FOUND_BETTER_PRICE','GIFT_ISSUE')
            THEN 'CUSTOMER_DECISION'
            WHEN rt.return_reason_code IN ('LATE_DELIVERY','SHIPPING_DAMAGE')
            THEN 'LOGISTICS'
            ELSE 'OTHER'
        END AS return_reason_category,

        -- Financial
        CAST(rt.return_amount   * rt.exchange_rate_to_usd AS DECIMAL(18,2)) AS return_amount_usd,
        CAST(rt.restocking_fee  * rt.exchange_rate_to_usd AS DECIMAL(18,2)) AS restocking_fee_usd,
        CAST(rt.refund_amount   * rt.exchange_rate_to_usd AS DECIMAL(18,2)) AS refund_amount_usd,

        -- Days from original order to return request
        DATEDIFF(DAY, o.order_date, rt.return_date) AS days_to_return,

        -- Is this a repeat returner?
        COUNT(rt.return_id) OVER (
            PARTITION BY rt.customer_id
        ) AS customer_total_returns_in_period,

        -- Return sequence per customer
        ROW_NUMBER() OVER (
            PARTITION BY rt.customer_id
            ORDER BY rt.return_date ASC
        ) AS customer_return_sequence

    FROM
        dbo.returns AS rt
        INNER JOIN dbo.orders AS o ON o.order_id = rt.order_id

    WHERE
        rt.return_date >= @ReportStartDate
        AND rt.return_date < DATEADD(DAY, 1, @ReportEndDate)
        AND rt.return_status NOT IN ('REJECTED')
        AND rt.is_test_return = 0
),

/*
================================================================================
  CTE 07: customer_order_history
  PURPOSE : Aggregate order-level metrics per customer.
            This becomes the primary input for CLV and RFM calculations.
================================================================================
*/
customer_order_history AS (
    SELECT
        ro.customer_id,

        -- Order counts
        COUNT(ro.order_id)                                           AS total_orders,
        COUNT(CASE WHEN ro.is_cancelled = 0 THEN ro.order_id END)   AS completed_orders,
        COUNT(CASE WHEN ro.is_cancelled = 1 THEN ro.order_id END)   AS cancelled_orders,
        COUNT(CASE WHEN ro.has_refund   = 1 THEN ro.order_id END)   AS refund_orders,
        COUNT(CASE WHEN ro.used_promotion = 1 THEN ro.order_id END) AS promo_orders,
        COUNT(CASE WHEN ro.is_mobile_order = 1 THEN ro.order_id END) AS mobile_orders,

        -- Revenue aggregates (completed orders only)
        SUM(CASE WHEN ro.is_cancelled = 0 THEN ro.total_usd        ELSE 0 END) AS gross_revenue_usd,
        SUM(CASE WHEN ro.is_cancelled = 0 THEN ro.net_revenue_usd  ELSE 0 END) AS net_revenue_usd,
        SUM(CASE WHEN ro.is_cancelled = 0 THEN ro.discount_usd     ELSE 0 END) AS total_discount_usd,
        SUM(CASE WHEN ro.is_cancelled = 0 THEN ro.refunded_usd     ELSE 0 END) AS total_refunded_usd,
        SUM(CASE WHEN ro.is_cancelled = 0 THEN ro.shipping_usd     ELSE 0 END) AS total_shipping_usd,
        SUM(CASE WHEN ro.is_cancelled = 0 THEN ro.tax_usd          ELSE 0 END) AS total_tax_usd,

        -- Average order values
        AVG(CASE WHEN ro.is_cancelled = 0 THEN ro.total_usd END)   AS avg_order_value_usd,
        MAX(CASE WHEN ro.is_cancelled = 0 THEN ro.total_usd END)   AS max_order_value_usd,
        MIN(CASE WHEN ro.is_cancelled = 0 THEN ro.total_usd END)   AS min_order_value_usd,

        -- Stddev of order values (consistency indicator)
        STDEV(CASE WHEN ro.is_cancelled = 0 THEN ro.total_usd END) AS stddev_order_value,

        -- Order dates
        MIN(ro.order_date)  AS first_order_date,
        MAX(ro.order_date)  AS last_order_date,
        DATEDIFF(DAY, MIN(ro.order_date), MAX(ro.order_date)) AS days_between_first_last_order,

        -- Recency in days (from report end date)
        DATEDIFF(DAY, MAX(ro.order_date), @ReportEndDate) AS days_since_last_order,

        -- Inter-order gap average (frequency proxy)
        CASE
            WHEN COUNT(ro.order_id) > 1
            THEN CAST(
                    DATEDIFF(DAY, MIN(ro.order_date), MAX(ro.order_date))
                    / (COUNT(ro.order_id) - 1.0)
                 AS DECIMAL(10,2))
            ELSE NULL
        END AS avg_days_between_orders,

        -- Channel mix
        CAST(
            COUNT(CASE WHEN ro.channel = 'WEB' THEN 1 END) * 100.0
            / NULLIF(COUNT(ro.order_id), 0)
        AS DECIMAL(10,2)) AS pct_orders_web,

        CAST(
            COUNT(CASE WHEN ro.channel = 'MOBILE_APP' THEN 1 END) * 100.0
            / NULLIF(COUNT(ro.order_id), 0)
        AS DECIMAL(10,2)) AS pct_orders_mobile,

        -- Cancellation and return rates
        CAST(
            COUNT(CASE WHEN ro.is_cancelled = 1 THEN 1 END) * 100.0
            / NULLIF(COUNT(ro.order_id), 0)
        AS DECIMAL(10,2)) AS cancellation_rate_pct,

        CAST(
            COUNT(CASE WHEN ro.has_refund = 1 THEN 1 END) * 100.0
            / NULLIF(COUNT(ro.order_id), 0)
        AS DECIMAL(10,2)) AS refund_rate_pct,

        -- Promotion usage rate
        CAST(
            COUNT(CASE WHEN ro.used_promotion = 1 THEN 1 END) * 100.0
            / NULLIF(COUNT(ro.order_id), 0)
        AS DECIMAL(10,2)) AS promo_usage_rate_pct,

        -- Preferred channel (most used)
        (
            SELECT TOP 1 inner_ro.channel
            FROM raw_orders AS inner_ro
            WHERE inner_ro.customer_id = ro.customer_id
            GROUP BY inner_ro.channel
            ORDER BY COUNT(*) DESC
        ) AS preferred_channel,

        -- Preferred payment method
        (
            SELECT TOP 1 inner_ro.payment_method
            FROM raw_orders AS inner_ro
            WHERE inner_ro.customer_id = ro.customer_id
            GROUP BY inner_ro.payment_method
            ORDER BY COUNT(*) DESC
        ) AS preferred_payment_method,

        -- Weekend vs weekday order preference
        CAST(
            SUM(ro.is_weekend_order) * 100.0
            / NULLIF(COUNT(ro.order_id), 0)
        AS DECIMAL(10,2)) AS pct_orders_weekend

    FROM
        raw_orders AS ro
    GROUP BY
        ro.customer_id
),

/*
================================================================================
  CTE 08: customer_lifetime_value
  PURPOSE : Compute CLV using a simple recency-weighted monetary model.
            Scores and tiers each customer based on projected annual value.
================================================================================
*/
customer_lifetime_value AS (
    SELECT
        coh.customer_id,
        coh.net_revenue_usd,
        coh.total_orders,
        coh.days_since_last_order,

        -- Annualised spend: project 365-day revenue based on period performance
        CASE
            WHEN DATEDIFF(DAY, coh.first_order_date, coh.last_order_date) >= 30
            THEN CAST(
                    coh.net_revenue_usd
                    / NULLIF(DATEDIFF(DAY, coh.first_order_date, coh.last_order_date), 0)
                    * 365.0
                 AS DECIMAL(18,2))
            ELSE coh.net_revenue_usd   -- not enough history; use actual
        END AS annualised_revenue_usd,

        -- Recency decay factor (exponential decay; half-life = 90 days)
        CAST(
            EXP(-0.693 * CAST(coh.days_since_last_order AS FLOAT) / 90.0)
        AS DECIMAL(10,6)) AS recency_decay_factor,

        -- CLV score = annualised revenue * recency decay
        CASE
            WHEN DATEDIFF(DAY, coh.first_order_date, coh.last_order_date) >= 30
            THEN CAST(
                    (coh.net_revenue_usd
                     / NULLIF(DATEDIFF(DAY, coh.first_order_date, coh.last_order_date), 0)
                     * 365.0)
                    * EXP(-0.693 * CAST(coh.days_since_last_order AS FLOAT) / 90.0)
                 AS DECIMAL(18,2))
            ELSE CAST(
                    coh.net_revenue_usd
                    * EXP(-0.693 * CAST(coh.days_since_last_order AS FLOAT) / 90.0)
                 AS DECIMAL(18,2))
        END AS clv_score,

        -- CLV tier
        CASE
            WHEN (CASE
                    WHEN DATEDIFF(DAY, coh.first_order_date, coh.last_order_date) >= 30
                    THEN coh.net_revenue_usd
                         / NULLIF(DATEDIFF(DAY, coh.first_order_date, coh.last_order_date), 0)
                         * 365.0
                    ELSE coh.net_revenue_usd
                  END
                 ) >= @HighValueThreshold          THEN 'HIGH_VALUE'
            WHEN (CASE
                    WHEN DATEDIFF(DAY, coh.first_order_date, coh.last_order_date) >= 30
                    THEN coh.net_revenue_usd
                         / NULLIF(DATEDIFF(DAY, coh.first_order_date, coh.last_order_date), 0)
                         * 365.0
                    ELSE coh.net_revenue_usd
                  END
                 ) >= @HighValueThreshold * 0.40   THEN 'MEDIUM_VALUE'
            ELSE 'LOW_VALUE'
        END AS clv_tier,

        -- Percentile rank by CLV score across all customers
        PERCENT_RANK() OVER (
            ORDER BY
                CASE
                    WHEN DATEDIFF(DAY, coh.first_order_date, coh.last_order_date) >= 30
                    THEN (coh.net_revenue_usd
                          / NULLIF(DATEDIFF(DAY, coh.first_order_date, coh.last_order_date), 0)
                          * 365.0)
                         * EXP(-0.693 * CAST(coh.days_since_last_order AS FLOAT) / 90.0)
                    ELSE coh.net_revenue_usd
                         * EXP(-0.693 * CAST(coh.days_since_last_order AS FLOAT) / 90.0)
                END ASC
        ) AS clv_percentile_rank,

        -- Ntile decile for CLV
        NTILE(10) OVER (
            ORDER BY
                CASE
                    WHEN DATEDIFF(DAY, coh.first_order_date, coh.last_order_date) >= 30
                    THEN (coh.net_revenue_usd
                          / NULLIF(DATEDIFF(DAY, coh.first_order_date, coh.last_order_date), 0)
                          * 365.0)
                         * EXP(-0.693 * CAST(coh.days_since_last_order AS FLOAT) / 90.0)
                    ELSE coh.net_revenue_usd
                         * EXP(-0.693 * CAST(coh.days_since_last_order AS FLOAT) / 90.0)
                END ASC
        ) AS clv_decile

    FROM
        customer_order_history AS coh
),

/*
================================================================================
  CTE 09: product_sales_metrics
  PURPOSE : Per-product revenue, volume and return metrics across the period.
            Rank products within their categories by revenue and units sold.
================================================================================
*/
product_sales_metrics AS (
    SELECT
        oli.product_id,
        p.sku,
        p.product_name,
        p.category_l1_name,
        p.category_l2_name,
        p.category_l3_name,
        p.brand_name,
        p.margin_band,
        p.price_tier,

        -- Volume
        COUNT(DISTINCT oli.order_id)              AS orders_containing_product,
        COUNT(DISTINCT ro.customer_id)            AS unique_customers_buying,
        SUM(oli.quantity)                         AS total_units_sold,
        AVG(CAST(oli.quantity AS DECIMAL(10,2)))  AS avg_units_per_order,

        -- Revenue
        SUM(CAST(oli.line_total * ro.exchange_rate_to_usd AS DECIMAL(18,2)))   AS gross_revenue_usd,
        SUM(CAST(oli.discount_amount * ro.exchange_rate_to_usd AS DECIMAL(18,2))) AS discount_given_usd,
        SUM(CAST(
                (oli.line_total - ISNULL(oli.discount_amount, 0))
                * ro.exchange_rate_to_usd
            AS DECIMAL(18,2)))                                                  AS net_revenue_usd,
        AVG(CAST(oli.unit_price * ro.exchange_rate_to_usd AS DECIMAL(18,2)))   AS avg_selling_price_usd,

        -- Return metrics
        COUNT(DISTINCT rt.return_id)              AS total_returns,
        SUM(ISNULL(rt_li.returned_quantity, 0))   AS total_units_returned,
        CAST(
            SUM(ISNULL(rt_li.returned_quantity, 0)) * 100.0
            / NULLIF(SUM(oli.quantity), 0)
        AS DECIMAL(10,2))                         AS return_rate_pct,

        -- Ranking within category
        RANK() OVER (
            PARTITION BY p.category_id_l3
            ORDER BY SUM(CAST(
                (oli.line_total - ISNULL(oli.discount_amount, 0))
                * ro.exchange_rate_to_usd
            AS DECIMAL(18,2))) DESC
        ) AS revenue_rank_in_category_l3,

        RANK() OVER (
            PARTITION BY p.category_id_l2
            ORDER BY SUM(oli.quantity) DESC
        ) AS volume_rank_in_category_l2,

        -- Revenue contribution pct within L1 category
        CAST(
            SUM(CAST(
                (oli.line_total - ISNULL(oli.discount_amount, 0))
                * ro.exchange_rate_to_usd
            AS DECIMAL(18,2)))
            * 100.0
            / NULLIF(
                SUM(SUM(CAST(
                    (oli.line_total - ISNULL(oli.discount_amount, 0))
                    * ro.exchange_rate_to_usd
                AS DECIMAL(18,2)))) OVER (PARTITION BY p.category_id_l1)
              , 0)
        AS DECIMAL(10,4))                          AS pct_revenue_share_in_l1

    FROM
        dbo.order_line_items AS oli
        INNER JOIN raw_orders   AS ro ON ro.order_id   = oli.order_id
        INNER JOIN raw_products AS p  ON p.product_id  = oli.product_id

        LEFT JOIN dbo.return_line_items AS rt_li
            ON rt_li.order_line_item_id = oli.line_item_id
        LEFT JOIN raw_returns AS rt
            ON rt.return_id = rt_li.return_id

    WHERE
        oli.is_void     = 0
        AND ro.is_cancelled = 0
    GROUP BY
        oli.product_id,
        p.sku,
        p.product_name,
        p.category_l1_name,
        p.category_l2_name,
        p.category_l3_name,
        p.category_id_l1,
        p.category_id_l2,
        p.category_id_l3,
        p.brand_name,
        p.margin_band,
        p.price_tier
),

/*
================================================================================
  CTE 10: category_performance
  PURPOSE : Rollup product sales to L2 category level.
            Adds period-over-period growth using prior-year data.
================================================================================
*/
category_performance AS (
    SELECT
        psm.category_l2_name,
        psm.category_l1_name,

        -- Current period
        SUM(psm.total_units_sold)                       AS total_units_current,
        SUM(psm.net_revenue_usd)                        AS net_revenue_current_usd,
        COUNT(DISTINCT psm.product_id)                  AS distinct_products,
        SUM(psm.unique_customers_buying)                AS total_buyers,
        AVG(psm.return_rate_pct)                        AS avg_return_rate_pct,

        -- Prior year (re-aggregate from base tables for YoY)
        ISNULL(py.net_revenue_prior_usd, 0)             AS net_revenue_prior_usd,

        -- YoY growth
        CASE
            WHEN ISNULL(py.net_revenue_prior_usd, 0) > 0
            THEN CAST(
                    (SUM(psm.net_revenue_usd) - py.net_revenue_prior_usd)
                    / py.net_revenue_prior_usd * 100.0
                 AS DECIMAL(10,2))
            ELSE NULL
        END AS revenue_yoy_growth_pct,

        -- Revenue rank across all L2 categories
        RANK() OVER (
            ORDER BY SUM(psm.net_revenue_usd) DESC
        ) AS revenue_rank_overall,

        -- Contribution to total portfolio revenue
        CAST(
            SUM(psm.net_revenue_usd) * 100.0
            / NULLIF(SUM(SUM(psm.net_revenue_usd)) OVER (), 0)
        AS DECIMAL(10,4)) AS pct_of_total_revenue

    FROM
        product_sales_metrics AS psm

        -- Prior year revenue per L2 category
        LEFT JOIN (
            SELECT
                p2.category_l2_name,
                SUM(CAST(
                    (oli2.line_total - ISNULL(oli2.discount_amount, 0))
                    * o2.exchange_rate_to_usd
                AS DECIMAL(18,2))) AS net_revenue_prior_usd
            FROM
                dbo.order_line_items AS oli2
                INNER JOIN dbo.orders   AS o2 ON o2.order_id  = oli2.order_id
                INNER JOIN raw_products AS p2 ON p2.product_id = oli2.product_id
            WHERE
                o2.order_date   >= @PriorYearStart
                AND o2.order_date < DATEADD(DAY, 1, @PriorYearEnd)
                AND o2.order_status NOT IN ('CANCELLED')
                AND o2.is_test_order = 0
                AND oli2.is_void = 0
            GROUP BY
                p2.category_l2_name
        ) AS py ON py.category_l2_name = psm.category_l2_name

    GROUP BY
        psm.category_l2_name,
        psm.category_l1_name,
        py.net_revenue_prior_usd
),

/*
================================================================================
  CTE 11: customer_rfm_scores
  PURPOSE : Raw Recency, Frequency, Monetary scores per customer.
            Scores are quintile-ranked (1-5) within the customer population.
================================================================================
*/
customer_rfm_scores AS (
    SELECT
        coh.customer_id,
        coh.days_since_last_order   AS recency_days,
        coh.completed_orders         AS frequency_count,
        coh.net_revenue_usd          AS monetary_value,

        -- Recency quintile (1 = most recent / best; ordered ascending days)
        NTILE(5) OVER (
            ORDER BY coh.days_since_last_order ASC
        ) AS recency_score_raw,

        -- Recency inverted so 5 = most recent = best
        6 - NTILE(5) OVER (
            ORDER BY coh.days_since_last_order ASC
        ) AS recency_score,

        -- Frequency quintile (5 = most frequent = best)
        NTILE(5) OVER (
            ORDER BY coh.completed_orders ASC
        ) AS frequency_score,

        -- Monetary quintile (5 = highest spend = best)
        NTILE(5) OVER (
            ORDER BY coh.net_revenue_usd ASC
        ) AS monetary_score,

        -- Combined RFM composite (weighted: R=40%, F=30%, M=30%)
        CAST(
            (6 - NTILE(5) OVER (ORDER BY coh.days_since_last_order ASC)) * 0.40
          + NTILE(5) OVER (ORDER BY coh.completed_orders ASC)            * 0.30
          + NTILE(5) OVER (ORDER BY coh.net_revenue_usd  ASC)            * 0.30
        AS DECIMAL(10,4)) AS rfm_composite_score

    FROM
        customer_order_history AS coh
    WHERE
        coh.completed_orders >= 1
),

/*
================================================================================
  CTE 12: customer_segments
  PURPOSE : Assign human-readable segment labels from RFM composite and
            individual scores. Segment logic follows standard marketing taxonomy.
================================================================================
*/
customer_segments AS (
    SELECT
        rfm.customer_id,
        rfm.recency_score,
        rfm.frequency_score,
        rfm.monetary_score,
        rfm.rfm_composite_score,
        rfm.recency_days,
        rfm.frequency_count,
        rfm.monetary_value,

        -- Segment label
        CASE
            WHEN rfm.recency_score  >= 4
             AND rfm.frequency_score >= 4
             AND rfm.monetary_score  >= 4  THEN 'CHAMPIONS'
            WHEN rfm.recency_score  >= 3
             AND rfm.frequency_score >= 3
             AND rfm.monetary_score  >= 3  THEN 'LOYAL_CUSTOMERS'
            WHEN rfm.recency_score  >= 4
             AND rfm.frequency_score <= 2  THEN 'PROMISING'
            WHEN rfm.recency_score  >= 4
             AND rfm.frequency_score >= 2
             AND rfm.monetary_score  >= 2  THEN 'RECENT_CUSTOMERS'
            WHEN rfm.recency_score  >= 3
             AND rfm.frequency_score >= 1
             AND rfm.monetary_score  >= 3  THEN 'POTENTIAL_LOYALIST'
            WHEN rfm.recency_score  <= 2
             AND rfm.frequency_score >= 4
             AND rfm.monetary_score  >= 4  THEN 'AT_RISK'
            WHEN rfm.recency_score  <= 1
             AND rfm.frequency_score >= 4
             AND rfm.monetary_score  >= 4  THEN 'CANT_LOSE_THEM'
            WHEN rfm.recency_score  <= 2
             AND rfm.frequency_score <= 2
             AND rfm.monetary_score  <= 2  THEN 'HIBERNATING'
            WHEN rfm.recency_score  <= 1
             AND rfm.frequency_score <= 1  THEN 'LOST'
            ELSE 'NEEDS_ATTENTION'
        END AS customer_segment,

        -- Segment priority for marketing action (1=highest priority)
        CASE
            WHEN rfm.recency_score  <= 1
             AND rfm.frequency_score >= 4  THEN 1   -- cant lose them
            WHEN rfm.recency_score  <= 2
             AND rfm.frequency_score >= 4  THEN 2   -- at risk
            WHEN rfm.rfm_composite_score >= 4.5     THEN 3   -- champions
            WHEN rfm.rfm_composite_score >= 3.5     THEN 4   -- loyal
            ELSE 5
        END AS segment_priority,

        -- Count of customers in same segment (for reporting)
        COUNT(*) OVER (
            PARTITION BY
                CASE
                    WHEN rfm.recency_score  >= 4
                     AND rfm.frequency_score >= 4
                     AND rfm.monetary_score  >= 4  THEN 'CHAMPIONS'
                    WHEN rfm.recency_score  >= 3
                     AND rfm.frequency_score >= 3
                     AND rfm.monetary_score  >= 3  THEN 'LOYAL_CUSTOMERS'
                    ELSE 'OTHER'
                END
        ) AS segment_customer_count
    FROM
        customer_rfm_scores AS rfm
),

/*
================================================================================
  CTE 13: regional_sales_summary
  PURPOSE : Revenue aggregated by customer region and quarter.
            Adds QoQ growth and ranks regions by performance.
================================================================================
*/
regional_sales_summary AS (
    SELECT
        rc.region,
        ro.order_quarter,
        ro.order_year,

        -- Current period metrics
        COUNT(DISTINCT ro.customer_id)                  AS active_customers,
        COUNT(ro.order_id)                              AS total_orders,
        SUM(ro.net_revenue_usd)                         AS net_revenue_usd,
        AVG(ro.total_usd)                               AS avg_order_value_usd,

        -- QoQ growth using LAG
        SUM(ro.net_revenue_usd)
          - LAG(SUM(ro.net_revenue_usd), 1, 0) OVER (
                PARTITION BY rc.region
                ORDER BY ro.order_year, ro.order_quarter
            )                                           AS qoq_revenue_delta_usd,

        CASE
            WHEN LAG(SUM(ro.net_revenue_usd), 1) OVER (
                    PARTITION BY rc.region
                    ORDER BY ro.order_year, ro.order_quarter
                 ) > 0
            THEN CAST(
                    (SUM(ro.net_revenue_usd)
                     - LAG(SUM(ro.net_revenue_usd), 1) OVER (
                           PARTITION BY rc.region
                           ORDER BY ro.order_year, ro.order_quarter
                       ))
                    / LAG(SUM(ro.net_revenue_usd), 1) OVER (
                          PARTITION BY rc.region
                          ORDER BY ro.order_year, ro.order_quarter
                      ) * 100.0
                 AS DECIMAL(10,2))
            ELSE NULL
        END AS qoq_revenue_growth_pct,

        -- Running total of revenue per region across quarters
        SUM(SUM(ro.net_revenue_usd)) OVER (
            PARTITION BY rc.region
            ORDER BY ro.order_year, ro.order_quarter
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS running_revenue_usd,

        -- Rank regions by revenue in this quarter
        RANK() OVER (
            PARTITION BY ro.order_year, ro.order_quarter
            ORDER BY SUM(ro.net_revenue_usd) DESC
        ) AS region_revenue_rank_in_quarter

    FROM
        raw_orders    AS ro
        INNER JOIN raw_customers AS rc ON rc.customer_id = ro.customer_id
    WHERE
        ro.is_cancelled = 0
    GROUP BY
        rc.region,
        ro.order_quarter,
        ro.order_year
),

/*
================================================================================
  CTE 14: daily_revenue_trends
  PURPOSE : Day-level revenue with 7-day and 30-day moving averages.
            Flags days that are statistical outliers (> 2 stdev from 30d mean).
================================================================================
*/
daily_revenue_trends AS (
    SELECT
        ro.order_date_only                              AS revenue_date,
        ro.order_year,
        ro.order_month,
        ro.order_quarter,

        -- Daily totals
        COUNT(DISTINCT ro.customer_id)                  AS unique_customers,
        COUNT(ro.order_id)                              AS order_count,
        SUM(ro.net_revenue_usd)                         AS daily_net_revenue_usd,
        AVG(ro.total_usd)                               AS avg_order_value,
        SUM(ro.is_mobile_order)                         AS mobile_orders,

        -- 7-day rolling average
        AVG(SUM(ro.net_revenue_usd)) OVER (
            ORDER BY ro.order_date_only
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ) AS revenue_7d_moving_avg,

        -- 30-day rolling average
        AVG(SUM(ro.net_revenue_usd)) OVER (
            ORDER BY ro.order_date_only
            ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
        ) AS revenue_30d_moving_avg,

        -- 30-day rolling standard deviation
        STDEV(SUM(ro.net_revenue_usd)) OVER (
            ORDER BY ro.order_date_only
            ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
        ) AS revenue_30d_stdev,

        -- Cumulative revenue year-to-date
        SUM(SUM(ro.net_revenue_usd)) OVER (
            PARTITION BY ro.order_year
            ORDER BY ro.order_date_only
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS ytd_revenue_usd,

        -- Day-over-day delta
        SUM(ro.net_revenue_usd)
          - LAG(SUM(ro.net_revenue_usd), 1, 0) OVER (
                ORDER BY ro.order_date_only
            )                                           AS dod_revenue_delta,

        -- Same day prior week delta
        SUM(ro.net_revenue_usd)
          - LAG(SUM(ro.net_revenue_usd), 7, 0) OVER (
                ORDER BY ro.order_date_only
            )                                           AS wow_revenue_delta

    FROM
        raw_orders AS ro
    WHERE
        ro.is_cancelled = 0
    GROUP BY
        ro.order_date_only,
        ro.order_year,
        ro.order_month,
        ro.order_quarter
),

/*
================================================================================
  CTE 15: churn_risk_indicators
  PURPOSE : Multi-signal churn risk score per customer.
            Combines recency, frequency decline, return behaviour and
            engagement signals into a 0-100 risk score.
================================================================================
*/
churn_risk_indicators AS (
    SELECT
        coh.customer_id,
        coh.days_since_last_order,
        coh.completed_orders,
        coh.avg_days_between_orders,
        coh.cancellation_rate_pct,
        coh.refund_rate_pct,
        coh.total_orders,

        -- Signal 1: Recency overdue ratio (days since last order / avg inter-order gap)
        -- > 1 means they are overdue vs their own pattern; higher = more at risk
        CASE
            WHEN ISNULL(coh.avg_days_between_orders, 0) > 0
            THEN CAST(
                    coh.days_since_last_order
                    / coh.avg_days_between_orders
                 AS DECIMAL(10,4))
            ELSE CAST(coh.days_since_last_order AS DECIMAL(10,4))
        END AS recency_overdue_ratio,

        -- Signal 2: Order velocity trend
        -- Compare orders in last 90 days vs orders 91-180 days ago
        ISNULL(recent.orders_last_90d,  0) AS orders_last_90d,
        ISNULL(prior.orders_prior_90d,  0) AS orders_prior_90d,

        CASE
            WHEN ISNULL(prior.orders_prior_90d, 0) > 0
            THEN CAST(
                    (ISNULL(recent.orders_last_90d, 0) - prior.orders_prior_90d)
                    * 100.0 / prior.orders_prior_90d
                 AS DECIMAL(10,2))
            ELSE NULL
        END AS order_velocity_trend_pct,

        -- Signal 3: Return rate signal (high returns = dissatisfaction)
        CASE
            WHEN coh.refund_rate_pct > 30 THEN 3
            WHEN coh.refund_rate_pct > 15 THEN 2
            WHEN coh.refund_rate_pct > 5  THEN 1
            ELSE 0
        END AS return_risk_signal,

        -- Signal 4: Days since last order exceeds churn window
        CASE
            WHEN coh.days_since_last_order >= @ChurnWindowDays THEN 1
            ELSE 0
        END AS is_past_churn_window,

        -- Composite churn risk score (0 = no risk, 100 = certain churn)
        LEAST(100,
            CAST(
                -- Recency component (weight 40)
                CASE
                    WHEN coh.days_since_last_order >= @ChurnWindowDays * 2 THEN 40
                    WHEN coh.days_since_last_order >= @ChurnWindowDays     THEN 25
                    WHEN coh.days_since_last_order >= @ChurnWindowDays * 0.75 THEN 15
                    ELSE 5
                END
                -- Velocity decline component (weight 30)
              + CASE
                    WHEN ISNULL(prior.orders_prior_90d, 0) > 0
                     AND ISNULL(recent.orders_last_90d, 0) < prior.orders_prior_90d
                    THEN CAST(
                            (prior.orders_prior_90d - ISNULL(recent.orders_last_90d, 0))
                            * 30.0 / prior.orders_prior_90d
                         AS DECIMAL(10,2))
                    WHEN ISNULL(prior.orders_prior_90d, 0) = 0
                     AND ISNULL(recent.orders_last_90d, 0) = 0
                    THEN 30
                    ELSE 0
                END
                -- Return risk component (weight 20)
              + CASE
                    WHEN coh.refund_rate_pct > 30 THEN 20
                    WHEN coh.refund_rate_pct > 15 THEN 12
                    WHEN coh.refund_rate_pct > 5  THEN 5
                    ELSE 0
                END
                -- Cancellation component (weight 10)
              + CASE
                    WHEN coh.cancellation_rate_pct > 20 THEN 10
                    WHEN coh.cancellation_rate_pct > 10 THEN 5
                    ELSE 0
                END
            AS DECIMAL(10,2))
        ) AS churn_risk_score,

        -- Churn risk tier
        CASE
            WHEN LEAST(100,
                    CAST(
                        CASE WHEN coh.days_since_last_order >= @ChurnWindowDays * 2 THEN 40
                             WHEN coh.days_since_last_order >= @ChurnWindowDays     THEN 25
                             ELSE 5 END
                      + CASE WHEN ISNULL(prior.orders_prior_90d, 0) > 0
                              AND ISNULL(recent.orders_last_90d, 0) < prior.orders_prior_90d
                             THEN CAST((prior.orders_prior_90d - ISNULL(recent.orders_last_90d,0))
                                       * 30.0 / prior.orders_prior_90d AS DECIMAL(10,2))
                             ELSE 0 END
                    AS DECIMAL(10,2))) >= 70 THEN 'HIGH_RISK'
            WHEN LEAST(100,
                    CAST(
                        CASE WHEN coh.days_since_last_order >= @ChurnWindowDays THEN 25
                             ELSE 5 END
                    AS DECIMAL(10,2))) >= 40 THEN 'MEDIUM_RISK'
            ELSE 'LOW_RISK'
        END AS churn_risk_tier

    FROM
        customer_order_history AS coh

        -- Orders in last 90 days
        LEFT JOIN (
            SELECT customer_id, COUNT(*) AS orders_last_90d
            FROM   raw_orders
            WHERE  order_date >= DATEADD(DAY, -90, @ReportEndDate)
              AND  is_cancelled = 0
            GROUP BY customer_id
        ) AS recent ON recent.customer_id = coh.customer_id

        -- Orders 91-180 days ago
        LEFT JOIN (
            SELECT customer_id, COUNT(*) AS orders_prior_90d
            FROM   raw_orders
            WHERE  order_date >= DATEADD(DAY, -180, @ReportEndDate)
              AND  order_date <  DATEADD(DAY,  -90, @ReportEndDate)
              AND  is_cancelled = 0
            GROUP BY customer_id
        ) AS prior ON prior.customer_id = coh.customer_id
),

/*
================================================================================
  CTE 16: promotion_effectiveness
  PURPOSE : Analyse the revenue lift and ROI of each promotion.
            Compares orders using promotion against matched baseline.
================================================================================
*/
promotion_effectiveness AS (
    SELECT
        rpr.promotion_id,
        rpr.promotion_code,
        rpr.promotion_name,
        rpr.promotion_type,
        rpr.discount_value,
        rpr.budget_usd,
        rpr.total_orders_using_promo,
        rpr.total_discount_given_usd,
        rpr.total_revenue_with_promo_usd,

        -- Average basket size with promo vs without
        promo_orders.avg_basket_with_promo,
        baseline.avg_basket_without_promo,

        -- Incremental basket lift
        CASE
            WHEN ISNULL(baseline.avg_basket_without_promo, 0) > 0
            THEN CAST(
                    promo_orders.avg_basket_with_promo
                    - baseline.avg_basket_without_promo
                 AS DECIMAL(18,2))
            ELSE NULL
        END AS incremental_basket_lift_usd,

        -- Revenue ROI = (net revenue with promo - discount) / discount
        CASE
            WHEN rpr.total_discount_given_usd > 0
            THEN CAST(
                    (rpr.total_revenue_with_promo_usd - rpr.total_discount_given_usd)
                    / rpr.total_discount_given_usd
                 AS DECIMAL(10,4))
            ELSE NULL
        END AS promo_roi,

        -- Budget remaining
        GREATEST(0, rpr.budget_usd - rpr.total_discount_given_usd) AS budget_remaining_usd,

        -- Rank promos by ROI
        RANK() OVER (
            ORDER BY
                CASE
                    WHEN rpr.total_discount_given_usd > 0
                    THEN (rpr.total_revenue_with_promo_usd - rpr.total_discount_given_usd)
                         / rpr.total_discount_given_usd
                    ELSE -999
                END DESC
        ) AS roi_rank,

        -- Rank promos by revenue generated
        RANK() OVER (
            ORDER BY rpr.total_revenue_with_promo_usd DESC
        ) AS revenue_rank

    FROM
        raw_promotions AS rpr

        -- Average basket for orders that USED this promo
        LEFT JOIN (
            SELECT
                ro.promotion_id,
                AVG(ro.total_usd) AS avg_basket_with_promo
            FROM  raw_orders AS ro
            WHERE ro.promotion_id IS NOT NULL
              AND ro.is_cancelled  = 0
            GROUP BY ro.promotion_id
        ) AS promo_orders ON promo_orders.promotion_id = rpr.promotion_id

        -- Baseline: avg basket across orders WITHOUT any promo in same period
        CROSS JOIN (
            SELECT AVG(ro2.total_usd) AS avg_basket_without_promo
            FROM   raw_orders AS ro2
            WHERE  ro2.promotion_id IS NULL
              AND  ro2.is_cancelled = 0
        ) AS baseline
),

/*
================================================================================
  CTE 17: inventory_health
  PURPOSE : Aggregate inventory signals per product across all warehouses.
            Compute a composite health score and surface reorder candidates.
================================================================================
*/
inventory_health AS (
    SELECT
        ri.product_id,
        rp.sku,
        rp.product_name,
        rp.category_l3_name,

        -- Across-warehouse aggregates (only freshest snapshot per product+warehouse)
        SUM(CASE WHEN ri.freshness_rank = 1 THEN ri.quantity_on_hand     ELSE 0 END) AS total_qty_on_hand,
        SUM(CASE WHEN ri.freshness_rank = 1 THEN ri.quantity_reserved     ELSE 0 END) AS total_qty_reserved,
        SUM(CASE WHEN ri.freshness_rank = 1 THEN ri.quantity_in_transit   ELSE 0 END) AS total_qty_in_transit,
        SUM(CASE WHEN ri.freshness_rank = 1 THEN ri.quantity_available    ELSE 0 END) AS total_qty_available,

        -- Days of cover (average across warehouses weighted by qty)
        AVG(CASE WHEN ri.freshness_rank = 1 THEN ri.days_of_cover END)   AS avg_days_of_cover,
        MIN(CASE WHEN ri.freshness_rank = 1 THEN ri.days_of_cover END)   AS min_days_of_cover,

        -- Worst stock status across warehouses
        MAX(CASE ri.stock_status
                WHEN 'OUT_OF_STOCK' THEN 4
                WHEN 'CRITICAL'     THEN 3
                WHEN 'LOW'          THEN 2
                ELSE 1
            END
        ) AS worst_stock_status_rank,

        CASE MAX(CASE ri.stock_status
                    WHEN 'OUT_OF_STOCK' THEN 4
                    WHEN 'CRITICAL'     THEN 3
                    WHEN 'LOW'          THEN 2
                    ELSE 1
                 END)
            WHEN 4 THEN 'OUT_OF_STOCK'
            WHEN 3 THEN 'CRITICAL'
            WHEN 2 THEN 'LOW'
            ELSE 'ADEQUATE'
        END AS worst_stock_status,

        -- Count warehouses in each state
        SUM(CASE WHEN ri.freshness_rank = 1 AND ri.stock_status = 'OUT_OF_STOCK' THEN 1 ELSE 0 END) AS warehouses_oos,
        SUM(CASE WHEN ri.freshness_rank = 1 AND ri.stock_status = 'CRITICAL'     THEN 1 ELSE 0 END) AS warehouses_critical,

        -- Reorder flag
        CASE
            WHEN SUM(CASE WHEN ri.freshness_rank = 1
                          THEN ri.quantity_available ELSE 0 END)
                 <= MIN(ri.reorder_point)
            THEN 1 ELSE 0
        END AS needs_reorder,

        -- Composite health score 0-100
        -- 100 = fully healthy; 0 = complete stock-out everywhere
        CAST(
            CASE
                WHEN SUM(CASE WHEN ri.freshness_rank = 1 THEN ri.quantity_available ELSE 0 END) = 0
                THEN 0
                WHEN AVG(CASE WHEN ri.freshness_rank = 1 THEN ri.days_of_cover END) IS NULL
                THEN 50
                ELSE LEAST(100,
                        AVG(CASE WHEN ri.freshness_rank = 1 THEN ri.days_of_cover END) * 2
                     )
            END
        AS DECIMAL(10,2)) AS inventory_health_score

    FROM
        raw_inventory AS ri
        INNER JOIN raw_products AS rp ON rp.product_id = ri.product_id
    GROUP BY
        ri.product_id,
        rp.sku,
        rp.product_name,
        rp.category_l3_name
)

/*
================================================================================
  FINAL SELECT: Customer 360
  PURPOSE : One row per customer combining all upstream CTE outputs.
            Produces the complete analytical record for BI / ML consumption.
================================================================================
*/
SELECT
    -- ===================== CUSTOMER IDENTITY =====================
    rc.customer_id,
    rc.external_customer_ref,
    rc.full_name,
    rc.email,
    rc.is_business_account,
    rc.business_name,
    rc.customer_tier,
    rc.account_status,
    rc.account_created_date,
    rc.account_tenure_days,
    rc.tenure_band,
    rc.acquisition_channel,
    rc.is_referred,
    rc.is_active,
    rc.is_fully_verified,
    rc.marketing_opt_in,
    rc.preferred_language,

    -- ===================== DEMOGRAPHICS =====================
    rc.age_years,
    rc.age_band,
    rc.gender,
    rc.country_code,
    rc.country_name,
    rc.state_province,
    rc.city,
    rc.region,
    rc.loyalty_tier,
    rc.loyalty_points_balance,
    rc.loyalty_rank_within_tier,
    rc.tenure_percentile_rank,

    -- ===================== ORDER BEHAVIOUR =====================
    ISNULL(coh.total_orders,        0) AS total_orders,
    ISNULL(coh.completed_orders,    0) AS completed_orders,
    ISNULL(coh.cancelled_orders,    0) AS cancelled_orders,
    ISNULL(coh.refund_orders,       0) AS refund_orders,
    ISNULL(coh.promo_orders,        0) AS promo_orders,
    ISNULL(coh.mobile_orders,       0) AS mobile_orders,
    coh.first_order_date,
    coh.last_order_date,
    coh.days_since_last_order,
    coh.avg_days_between_orders,
    coh.days_between_first_last_order,
    coh.preferred_channel,
    coh.preferred_payment_method,
    ISNULL(coh.pct_orders_web,      0) AS pct_orders_web,
    ISNULL(coh.pct_orders_mobile,   0) AS pct_orders_mobile,
    ISNULL(coh.pct_orders_weekend,  0) AS pct_orders_weekend,
    ISNULL(coh.cancellation_rate_pct, 0) AS cancellation_rate_pct,
    ISNULL(coh.refund_rate_pct,     0) AS refund_rate_pct,
    ISNULL(coh.promo_usage_rate_pct,0) AS promo_usage_rate_pct,

    -- ===================== REVENUE =====================
    ISNULL(coh.gross_revenue_usd,   0) AS gross_revenue_usd,
    ISNULL(coh.net_revenue_usd,     0) AS net_revenue_usd,
    ISNULL(coh.total_discount_usd,  0) AS total_discount_received_usd,
    ISNULL(coh.total_refunded_usd,  0) AS total_refunded_usd,
    ISNULL(coh.avg_order_value_usd, 0) AS avg_order_value_usd,
    ISNULL(coh.max_order_value_usd, 0) AS max_order_value_usd,
    ISNULL(coh.stddev_order_value,  0) AS stddev_order_value,

    -- ===================== CLV =====================
    ISNULL(clv.annualised_revenue_usd,  0)    AS annualised_revenue_usd,
    ISNULL(clv.clv_score,               0)    AS clv_score,
    ISNULL(clv.clv_tier,        'LOW_VALUE')  AS clv_tier,
    ISNULL(clv.clv_percentile_rank,     0)    AS clv_percentile_rank,
    ISNULL(clv.clv_decile,              1)    AS clv_decile,
    ISNULL(clv.recency_decay_factor,    0)    AS recency_decay_factor,

    -- ===================== RFM SEGMENTATION =====================
    ISNULL(cs.recency_score,        1)        AS rfm_recency_score,
    ISNULL(cs.frequency_score,      1)        AS rfm_frequency_score,
    ISNULL(cs.monetary_score,       1)        AS rfm_monetary_score,
    ISNULL(cs.rfm_composite_score,  1.0)      AS rfm_composite_score,
    ISNULL(cs.customer_segment, 'LOST')       AS customer_segment,
    ISNULL(cs.segment_priority,     5)        AS segment_priority,
    ISNULL(cs.segment_customer_count, 0)      AS segment_size,

    -- ===================== CHURN RISK =====================
    ISNULL(churn.churn_risk_score,  100)      AS churn_risk_score,
    ISNULL(churn.churn_risk_tier, 'HIGH_RISK') AS churn_risk_tier,
    ISNULL(churn.is_past_churn_window, 1)     AS is_past_churn_window,
    ISNULL(churn.recency_overdue_ratio, 99)   AS recency_overdue_ratio,
    ISNULL(churn.order_velocity_trend_pct, -100) AS order_velocity_trend_pct,
    ISNULL(churn.orders_last_90d,   0)        AS orders_last_90d,
    ISNULL(churn.orders_prior_90d,  0)        AS orders_prior_90d,

    -- ===================== RETURN BEHAVIOUR =====================
    ISNULL(ret_summary.total_returns,            0) AS total_returns,
    ISNULL(ret_summary.merchant_fault_returns,   0) AS merchant_fault_returns,
    ISNULL(ret_summary.customer_decision_returns,0) AS customer_decision_returns,
    ISNULL(ret_summary.total_return_value_usd,   0) AS total_return_value_usd,
    ret_summary.latest_return_date,

    -- ===================== TOP PURCHASE CATEGORY =====================
    top_cat.top_category_l1,
    top_cat.top_category_l2,
    ISNULL(top_cat.top_category_revenue_usd, 0)   AS top_category_revenue_usd,

    -- ===================== REGIONAL CONTEXT =====================
    ISNULL(rss.net_revenue_usd, 0)                AS region_revenue_current_quarter,
    ISNULL(rss.qoq_revenue_growth_pct, 0)         AS region_qoq_growth_pct,
    ISNULL(rss.region_revenue_rank_in_quarter, 99) AS region_rank_in_quarter,

    -- ===================== LAST PROMOTION USED =====================
    last_promo.promotion_code                     AS last_promotion_code_used,
    last_promo.promotion_type                     AS last_promotion_type_used,
    last_promo.promo_roi                          AS last_promo_roi,

    -- ===================== DATA QUALITY FLAGS =====================
    CASE
        WHEN coh.customer_id IS NULL    THEN 1 ELSE 0
    END AS flag_no_orders_in_period,

    CASE
        WHEN rc.email IS NULL
          OR rc.email NOT LIKE '%@%.%'  THEN 1 ELSE 0
    END AS flag_invalid_email,

    CASE
        WHEN coh.cancellation_rate_pct > 50 THEN 1 ELSE 0
    END AS flag_high_cancellation,

    -- ===================== RECORD METADATA =====================
    GETDATE()               AS record_generated_at,
    @ReportStartDate        AS report_period_start,
    @ReportEndDate          AS report_period_end,
    @@SERVERNAME            AS source_server,
    DB_NAME()               AS source_database

FROM
    raw_customers AS rc

    -- Order history (left join — some customers may have no orders in period)
    LEFT JOIN customer_order_history    AS coh   ON coh.customer_id   = rc.customer_id
    LEFT JOIN customer_lifetime_value   AS clv   ON clv.customer_id   = rc.customer_id
    LEFT JOIN customer_segments         AS cs    ON cs.customer_id    = rc.customer_id
    LEFT JOIN churn_risk_indicators     AS churn ON churn.customer_id = rc.customer_id

    -- Return summary per customer
    LEFT JOIN (
        SELECT
            customer_id,
            COUNT(*)                                                AS total_returns,
            SUM(CASE WHEN return_reason_category = 'MERCHANT_FAULT'      THEN 1 ELSE 0 END) AS merchant_fault_returns,
            SUM(CASE WHEN return_reason_category = 'CUSTOMER_DECISION'   THEN 1 ELSE 0 END) AS customer_decision_returns,
            SUM(return_amount_usd)                                  AS total_return_value_usd,
            MAX(return_date)                                        AS latest_return_date
        FROM  raw_returns
        GROUP BY customer_id
    ) AS ret_summary ON ret_summary.customer_id = rc.customer_id

    -- Customer's top revenue category
    LEFT JOIN (
        SELECT
            t.customer_id,
            t.category_l1_name  AS top_category_l1,
            t.category_l2_name  AS top_category_l2,
            t.customer_cat_revenue AS top_category_revenue_usd
        FROM (
            SELECT
                ro_inner.customer_id,
                rp_inner.category_l1_name,
                rp_inner.category_l2_name,
                SUM(CAST(oli_inner.line_total * ro_inner.exchange_rate_to_usd AS DECIMAL(18,2)))
                    AS customer_cat_revenue,
                ROW_NUMBER() OVER (
                    PARTITION BY ro_inner.customer_id
                    ORDER BY SUM(CAST(oli_inner.line_total * ro_inner.exchange_rate_to_usd AS DECIMAL(18,2))) DESC
                ) AS cat_rank
            FROM
                dbo.order_line_items AS oli_inner
                INNER JOIN raw_orders   AS ro_inner ON ro_inner.order_id   = oli_inner.order_id
                INNER JOIN raw_products AS rp_inner ON rp_inner.product_id = oli_inner.product_id
            WHERE
                oli_inner.is_void   = 0
                AND ro_inner.is_cancelled = 0
            GROUP BY
                ro_inner.customer_id,
                rp_inner.category_l1_name,
                rp_inner.category_l2_name
        ) AS t
        WHERE t.cat_rank = 1
    ) AS top_cat ON top_cat.customer_id = rc.customer_id

    -- Most recent quarter regional summary for this customer's region
    LEFT JOIN (
        SELECT *
        FROM   regional_sales_summary
        WHERE  order_year    = YEAR(@ReportEndDate)
          AND  order_quarter = DATEPART(QUARTER, @ReportEndDate)
    ) AS rss ON rss.region = rc.region

    -- Last promotion the customer used
    LEFT JOIN (
        SELECT
            lp.customer_id,
            pe.promotion_code,
            pe.promotion_type,
            pe.promo_roi
        FROM (
            SELECT
                customer_id,
                promotion_id,
                ROW_NUMBER() OVER (
                    PARTITION BY customer_id
                    ORDER BY order_date DESC
                ) AS promo_use_rank
            FROM  raw_orders
            WHERE promotion_id IS NOT NULL
              AND is_cancelled  = 0
        ) AS lp
        INNER JOIN promotion_effectiveness AS pe
            ON pe.promotion_id = lp.promotion_id
        WHERE lp.promo_use_rank = 1
    ) AS last_promo ON last_promo.customer_id = rc.customer_id

WHERE
    -- Only include customers who are active OR had orders in the period
    (rc.account_status = 'ACTIVE'
     OR coh.customer_id IS NOT NULL)

ORDER BY
    clv.clv_score DESC NULLS LAST,
    coh.net_revenue_usd DESC,
    rc.customer_id ASC;
