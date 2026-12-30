"""TPC-H schema for counterexample search: types, keys, NOT NULL, realistic domains, foreign keys."""
from .schema import Column, Schema

V = "VARCHAR(64)"
D = "DECIMAL(15,2)"


def _t(*cols, pk=()):
    return [Column(n, ty, nullable=False, pk=n in pk, domain=dom) for n, ty, dom in
            ((c + ((),) if len(c) == 2 else c) for c in cols)]


TPCH = Schema(
    tables={
        "region": _t(("r_regionkey", "INT"), ("r_name", V, ("AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST")),
                     ("r_comment", V), pk=("r_regionkey",)),
        "nation": _t(("n_nationkey", "INT"), ("n_name", V, ("FRANCE", "GERMANY", "BRAZIL", "CHINA", "JAPAN")),
                     ("n_regionkey", "INT"), ("n_comment", V), pk=("n_nationkey",)),
        "supplier": _t(("s_suppkey", "BIGINT"), ("s_name", V), ("s_address", V), ("s_nationkey", "INT"),
                       ("s_phone", V), ("s_acctbal", D), ("s_comment", V), pk=("s_suppkey",)),
        "customer": _t(("c_custkey", "BIGINT"), ("c_name", V), ("c_address", V), ("c_nationkey", "INT"), ("c_phone", V),
                       ("c_acctbal", D), ("c_mktsegment", V, ("AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY")),
                       ("c_comment", V), pk=("c_custkey",)),
        "part": _t(("p_partkey", "BIGINT"), ("p_name", V), ("p_mfgr", V, ("Manufacturer#1", "Manufacturer#2")),
                   ("p_brand", V, ("Brand#12", "Brand#23", "Brand#34")), ("p_type", V, ("PROMO BRUSHED COPPER", "STANDARD POLISHED TIN", "ECONOMY ANODIZED STEEL")),
                   ("p_size", "INT"), ("p_container", V, ("SM CASE", "MED BOX", "LG PACK")), ("p_retailprice", D),
                   ("p_comment", V), pk=("p_partkey",)),
        "partsupp": _t(("ps_partkey", "BIGINT"), ("ps_suppkey", "BIGINT"), ("ps_availqty", "BIGINT"), ("ps_supplycost", D),
                       ("ps_comment", V), pk=("ps_partkey",)),
        "orders": _t(("o_orderkey", "BIGINT"), ("o_custkey", "BIGINT"), ("o_orderstatus", V, ("F", "O", "P")),
                     ("o_totalprice", D), ("o_orderdate", "DATE"),
                     ("o_orderpriority", V, ("1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW")),
                     ("o_clerk", V), ("o_shippriority", "INT"), ("o_comment", V), pk=("o_orderkey",)),
        "lineitem": _t(("l_orderkey", "BIGINT"), ("l_partkey", "BIGINT"), ("l_suppkey", "BIGINT"), ("l_linenumber", "BIGINT"),
                       ("l_quantity", D), ("l_extendedprice", D), ("l_discount", D), ("l_tax", D),
                       ("l_returnflag", V, ("A", "N", "R")), ("l_linestatus", V, ("O", "F")), ("l_shipdate", "DATE"),
                       ("l_commitdate", "DATE"), ("l_receiptdate", "DATE"),
                       ("l_shipinstruct", V, ("DELIVER IN PERSON", "COLLECT COD", "NONE", "TAKE BACK RETURN")),
                       ("l_shipmode", V, ("AIR", "MAIL", "SHIP", "TRUCK", "RAIL", "REG AIR", "FOB")), ("l_comment", V),
                       pk=("l_linenumber",)),
    },
    fks={("nation", "n_regionkey"): ("region", "r_regionkey"), ("supplier", "s_nationkey"): ("nation", "n_nationkey"),
         ("customer", "c_nationkey"): ("nation", "n_nationkey"), ("partsupp", "ps_suppkey"): ("supplier", "s_suppkey"),
         ("orders", "o_custkey"): ("customer", "c_custkey"), ("lineitem", "l_orderkey"): ("orders", "o_orderkey"),
         ("lineitem", "l_partkey"): ("part", "p_partkey"), ("lineitem", "l_suppkey"): ("supplier", "s_suppkey")},
    order=["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"],
)
