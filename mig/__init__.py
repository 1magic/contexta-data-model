"""Spark 清洗作业层（迁移入口）。

放进来的作业有个共同特征：**纯 SQL 算不动**，或者算得动的那个引擎选错了。
第一推动力是吞吐 —— 批量清洗是 Spark 的活，Trino 是给交互查询用的。

产出表落在 `lakehouse/mig_tables.py` 定义的 `mig` schema，由 SQLMesh 以 EXTERNAL
方式声明只读。写入者与读取者的分工在命名上就分开，见那个文件的模块注释。
"""
