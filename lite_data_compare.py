#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Lite Data Compare

A lightweight tool for comparing data between PostgreSQL and Apache Doris databases,
checking data completeness and consistency after ETL processes.

Author: Lite Data Compare Contributors
License: MIT
Version: 1.0.0
"""

__version__ = "1.0.0"
__author__ = "Lite Data Compare Contributors"

import argparse
import json
import csv
import sys
from datetime import datetime
from typing import Dict, List, Tuple, Optional
import psycopg2
import pymysql
from psycopg2.extras import RealDictCursor
from pymysql.cursors import DictCursor

class DatabaseConnector:
    """
    Database connection manager for PostgreSQL and Doris.
    
    Provides static methods to establish connections to PostgreSQL and Doris databases.
    """
    
    @staticmethod
    def connect_pg(host: str, port: int, database: str, user: str, password: str):
        """
        Connect to PostgreSQL database.
        
        Args:
            host: PostgreSQL host address
            port: PostgreSQL port number
            database: Database name
            user: Username
            password: Password
            
        Returns:
            Connection object if successful, None otherwise
        """
        try:
            conn = psycopg2.connect(
                host=host,
                port=port,
                database=database,
                user=user,
                password=password,
                connect_timeout=10
            )
            return conn
        except Exception as e:
            print(f"[错误] PostgreSQL连接失败 [{database}]: {str(e)}")
            return None
    
    @staticmethod
    def connect_doris(host: str, port: int, user: str, password: str):
        """
        Connect to Doris database (via MySQL protocol).
        
        Args:
            host: Doris host address
            port: Doris port number (usually 9030 for MySQL protocol)
            user: Username
            password: Password
            
        Returns:
            Connection object if successful, None otherwise
        """
        try:
            conn = pymysql.connect(
                host=host,
                port=port,
                user=user,
                password=password,
                connect_timeout=10,
                charset='utf8mb4'
            )
            return conn
        except Exception as e:
            print(f"[错误] Doris连接失败: {str(e)}")
            return None


class TableDiscoverer:
    """
    Table discovery utility for PostgreSQL and Doris databases.
    
    Provides methods to discover tables and map table names between PostgreSQL and Doris.
    """
    
    @staticmethod
    def get_pg_tables(pg_conn, schema: str) -> List[str]:
        """
        Get all tables from PostgreSQL schema.
        
        Args:
            pg_conn: PostgreSQL connection object
            schema: Schema name
            
        Returns:
            List of table names
        """
        try:
            cursor = pg_conn.cursor()
            query = """
                SELECT table_name 
                FROM information_schema.tables 
                WHERE table_schema = %s 
                AND table_type = 'BASE TABLE'
                ORDER BY table_name
            """
            cursor.execute(query, (schema,))
            tables = [row[0] for row in cursor.fetchall()]
            cursor.close()
            return tables
        except Exception as e:
            print(f"[错误] 获取PG表列表失败 [{schema}]: {str(e)}")
            return []
    
    @staticmethod
    def check_doris_table_exists(doris_conn, database: str, table: str) -> bool:
        """
        Check if a table exists in Doris database.
        
        Args:
            doris_conn: Doris connection object
            database: Database name
            table: Table name
            
        Returns:
            True if table exists, False otherwise
        """
        try:
            cursor = doris_conn.cursor()
            query = f"SHOW TABLES FROM `{database}` LIKE '{table}'"
            cursor.execute(query)
            result = cursor.fetchone()
            cursor.close()
            return result is not None
        except Exception as e:
            print(f"[警告] 检查Doris表失败 [{database}.{table}]: {str(e)}")
            return False
    
    @staticmethod
    def map_table_name(pg_database: str, pg_table: str, database_mapping: Optional[Dict[str, str]] = None) -> Tuple[str, str]:
        """
        Map PostgreSQL table name to Doris table name.
        
        Mapping rules:
        - Database: {pg_database} -> ods_{pg_database} (or custom mapping)
        - Table: {pg_table} -> ods_{pg_table}_i
        
        Args:
            pg_database: PostgreSQL database name
            pg_table: PostgreSQL table name
            database_mapping: Optional custom database name mapping dictionary
            
        Returns:
            Tuple of (doris_database, doris_table)
        """
        # Use custom mapping if configured, otherwise use default rule: ods_{pg_database}
        if database_mapping and pg_database in database_mapping:
            doris_database = database_mapping[pg_database]
        else:
            doris_database = f"ods_{pg_database}"
        doris_table = f"ods_{pg_table}_i"
        return doris_database, doris_table


class DataCounter:
    """
    Data counter utility for counting records in PostgreSQL and Doris tables.
    
    Provides methods to count data records at a specific time point.
    """
    
    @staticmethod
    def count_pg_data(pg_conn, schema: str, table: str, time_point: str, time_column: str = 'update_time') -> Optional[int]:
        """
        Count records in PostgreSQL table up to a specific time point.
        
        Args:
            pg_conn: PostgreSQL connection object
            schema: Schema name
            table: Table name
            time_point: Time point in format 'YYYY-MM-DD HH:MM:SS'
            time_column: Name of the time column (default: 'update_time')
            
        Returns:
            Record count if successful, None if column doesn't exist or error occurs
        """
        try:
            cursor = pg_conn.cursor()
            # 先检查字段是否存在
            check_query = """
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_schema = %s 
                AND table_name = %s 
                AND column_name = %s
            """
            cursor.execute(check_query, (schema, table, time_column))
            if not cursor.fetchone():
                cursor.close()
                return None  # 字段不存在
            
            query = f"""
                SELECT COUNT(*) as cnt 
                FROM "{schema}"."{table}" 
                WHERE {time_column} <= %s
            """
            cursor.execute(query, (time_point,))
            result = cursor.fetchone()
            cursor.close()
            return result[0] if result else 0
        except Exception as e:
            print(f"[警告] 统计PG数据量失败 [{schema}.{table}]: {str(e)}")
            return None
    
    @staticmethod
    def count_doris_data(doris_conn, database: str, table: str, time_point: str, time_column: str = 'update_time') -> Optional[int]:
        """
        Count records in Doris table up to a specific time point.
        
        If the table has a 'row_kind' column, only counts records with row_kind in ('+I', '+U').
        
        Args:
            doris_conn: Doris connection object
            database: Database name
            table: Table name
            time_point: Time point in format 'YYYY-MM-DD HH:MM:SS'
            time_column: Name of the time column (default: 'update_time')
            
        Returns:
            Record count if successful, None if column doesn't exist or error occurs
        """
        try:
            cursor = doris_conn.cursor()
            # Check if time column and row_kind column exist in a single query
            check_columns_query = f"""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_schema = '{database}' 
                AND table_name = '{table}' 
                AND column_name IN ('{time_column}', 'row_kind')
            """
            cursor.execute(check_columns_query)
            columns = {row[0] for row in cursor.fetchall()}
            
            # 检查时间字段是否存在
            if time_column not in columns:
                cursor.close()
                return None  # 时间字段不存在
            
            # 检查是否有row_kind字段
            has_row_kind = 'row_kind' in columns
            
            # 构建查询语句
            if has_row_kind:
                query = f"""
                    SELECT COUNT(*) as cnt 
                    FROM `{database}`.`{table}` 
                    WHERE {time_column} <= %s 
                    AND row_kind IN ('+I', '+U')
                """
            else:
                query = f"""
                    SELECT COUNT(*) as cnt 
                    FROM `{database}`.`{table}` 
                    WHERE {time_column} <= %s
                """
            
            cursor.execute(query, (time_point,))
            result = cursor.fetchone()
            cursor.close()
            return result[0] if result else 0
        except Exception as e:
            print(f"[警告] 统计Doris数据量失败 [{database}.{table}]: {str(e)}")
            return None


class DataComparator:
    """
    Data comparison analyzer for comparing PostgreSQL and Doris databases.
    
    Compares tables and data volumes between source and target databases.
    """
    
    def __init__(self, time_point: str, time_column: str = 'update_time'):
        """
        Initialize DataComparator.
        
        Args:
            time_point: Time point for comparison in format 'YYYY-MM-DD HH:MM:SS'
            time_column: Name of the time column (default: 'update_time')
        """
        self.time_point = time_point
        self.time_column = time_column
    
    def compare_database(self, pg_config: Dict, doris_config: Dict, pg_database: str, pg_schema: str = 'T001', database_mapping: Optional[Dict[str, str]] = None) -> Dict:
        """
        Compare a single PostgreSQL database with corresponding Doris database.
        
        Args:
            pg_config: PostgreSQL configuration dictionary
            doris_config: Doris configuration dictionary
            pg_database: PostgreSQL database name
            pg_schema: PostgreSQL schema name (default: 'T001')
            database_mapping: Optional custom database name mapping
            
        Returns:
            Dictionary containing comparison results, None if connection fails
        """
        print(f"\n{'='*60}")
        print(f"[报告] 开始比对库: {pg_database} (Schema: {pg_schema})")
        print(f"{'='*60}")
        
        # 连接数据库
        pg_conn = DatabaseConnector.connect_pg(
            host=pg_config['host'],
            port=pg_config['port'],
            database=pg_database,
            user=pg_config['user'],
            password=pg_config['password']
        )
        if not pg_conn:
            return None
        
        doris_conn = DatabaseConnector.connect_doris(
            host=doris_config['host'],
            port=doris_config['port'],
            user=doris_config['user'],
            password=doris_config['password']
        )
        if not doris_conn:
            pg_conn.close()
            return None
        
        # 获取PG表列表
        print(f"[查找] 正在获取PG表列表 (Schema: {pg_schema})...")
        pg_tables = TableDiscoverer.get_pg_tables(pg_conn, pg_schema)
        print(f"   发现 {len(pg_tables)} 个表")
        
        # 比对结果
        results = {
            'database': pg_database,
            'schema': pg_schema,
            'time_point': self.time_point,
            'tables': [],
            'summary': {
                'total_tables': len(pg_tables),
                'collected_tables': 0,
                'not_collected_tables': 0,
                'consistent_tables': 0,
                'diff_tables': 0,
                'error_tables': 0
            }
        }
        
        # Compare tables one by one
        for pg_table in pg_tables:
            doris_database, doris_table = TableDiscoverer.map_table_name(pg_database, pg_table, database_mapping)
            
            # Check if table exists in Doris
            exists = TableDiscoverer.check_doris_table_exists(doris_conn, doris_database, doris_table)
            
            table_result = {
                'pg_table': pg_table,
                'doris_database': doris_database,
                'doris_table': doris_table,
                'collected': exists,
                'pg_count': None,
                'doris_count': None,
                'diff': None,
                'status': '未采集' if not exists else '待比对'
            }
            
            if exists:
                # Count data volume
                print(f"  [比对] 比对表: {pg_table} -> {doris_table}")
                pg_count = DataCounter.count_pg_data(pg_conn, pg_schema, pg_table, self.time_point, self.time_column)
                doris_count = DataCounter.count_doris_data(doris_conn, doris_database, doris_table, self.time_point, self.time_column)
                
                table_result['pg_count'] = pg_count
                table_result['doris_count'] = doris_count
                
                # If Doris data count is 0, mark as not collected
                if doris_count == 0:
                    table_result['collected'] = False
                    table_result['status'] = '未采集'
                    results['summary']['not_collected_tables'] += 1
                elif pg_count is None or doris_count is None:
                    table_result['status'] = '字段不存在或统计失败'
                    results['summary']['error_tables'] += 1
                else:
                    results['summary']['collected_tables'] += 1
                    table_result['diff'] = pg_count - doris_count
                    if table_result['diff'] == 0:
                        table_result['status'] = '一致'
                        results['summary']['consistent_tables'] += 1
                    else:
                        table_result['status'] = '差异'
                        results['summary']['diff_tables'] += 1
            else:
                results['summary']['not_collected_tables'] += 1
            
            results['tables'].append(table_result)
        
        # Close connections
        pg_conn.close()
        doris_conn.close()
        
        # Print summary
        self._print_summary(results['summary'])
        
        return results
    
    def _print_summary(self, summary: Dict):
        """
        Print comparison summary.
        
        Args:
            summary: Summary dictionary containing comparison statistics
        """
        print(f"\n[摘要] 比对摘要:")
        print(f"   总表数: {summary['total_tables']}")
        print(f"   已采集: {summary['collected_tables']}")
        print(f"   未采集: {summary['not_collected_tables']}")
        print(f"   数据一致: {summary['consistent_tables']}")
        print(f"   数据差异: {summary['diff_tables']}")
        if summary['error_tables'] > 0:
            print(f"   统计失败: {summary['error_tables']}")


class ReportGenerator:
    """
    Report generator for data comparison results.
    
    Provides methods to generate console reports, CSV files, and save results to Doris.
    """
    
    @staticmethod
    def create_result_table(doris_conn, database: str, table: str):
        """
        Create result storage table in Doris if it doesn't exist.
        
        Args:
            doris_conn: Doris connection object
            database: Database name
            table: Table name
        """
        try:
            cursor = doris_conn.cursor()
            # 创建数据库（如果不存在）
            create_db_sql = f"CREATE DATABASE IF NOT EXISTS `{database}`"
            cursor.execute(create_db_sql)
            
            # 创建表（如果不存在）
            create_table_sql = f"""
                CREATE TABLE IF NOT EXISTS `{database}`.`{table}` (
                    `id` BIGINT NOT NULL AUTO_INCREMENT  ,
                    `database_name` VARCHAR(100) COMMENT '库名',
                    `schema_name` VARCHAR(100) COMMENT 'Schema',
                    `pg_table_name` VARCHAR(200) COMMENT 'PG表名',
                    `doris_database_name` VARCHAR(100) COMMENT 'Doris库名',
                    `doris_table_name` VARCHAR(200) COMMENT 'Doris表名',
                    `is_collected` VARCHAR(10) COMMENT '是否采集',
                    `pg_count` BIGINT COMMENT 'PG数据量',
                    `doris_count` BIGINT COMMENT 'Doris数据量',
                    `diff_count` BIGINT COMMENT '差异',
                    `status` VARCHAR(50) COMMENT '状态',
                    `check_time` DATETIME COMMENT '核对时间',
                    `insert_time` DATETIME COMMENT '数据插入时间'
                ) ENGINE=OLAP
                UNIQUE KEY(`id`)
                DISTRIBUTED BY HASH(`id`) BUCKETS 10
                PROPERTIES (
                    "replication_allocation" = "tag.location.default: 1",
                    "in_memory" = "false",
                    "storage_format" = "V2"
                )
            """
            cursor.execute(create_table_sql)
            doris_conn.commit()
            cursor.close()
            print(f"[成功] 结果表已准备: {database}.{table}")
        except Exception as e:
            print(f"[警告] 创建结果表失败 [{database}.{table}]: {str(e)}")
    
    @staticmethod
    def save_to_doris(all_results: List[Dict], doris_conn, database: str, table: str, check_time: str):
        """
        Save comparison results to Doris table.
        
        Uses batch insert for better performance.
        
        Args:
            all_results: List of comparison result dictionaries
            doris_conn: Doris connection object
            database: Database name for result table
            table: Table name for result table
            check_time: Check time point in format 'YYYY-MM-DD HH:MM:SS'
        """
        try:
            # 创建表（如果不存在）
            ReportGenerator.create_result_table(doris_conn, database, table)
            
            cursor = doris_conn.cursor()
            insert_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            
            insert_sql = f"""
                INSERT INTO `{database}`.`{table}` (
                    database_name, schema_name, pg_table_name, doris_database_name, 
                    doris_table_name, is_collected, pg_count, doris_count, 
                    diff_count, status, check_time, insert_time
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """
            
            # Prepare batch insert data
            batch_values = []
            for result in all_results:
                if not result:
                    continue
                
                for table_data in result['tables']:
                    values = (
                        result['database'],
                        result['schema'],
                        table_data['pg_table'],
                        table_data['doris_database'],
                        table_data['doris_table'],
                        '是' if table_data['collected'] else '否',
                        table_data['pg_count'] if table_data['pg_count'] is not None else None,
                        table_data['doris_count'] if table_data['doris_count'] is not None else None,
                        table_data['diff'] if table_data['diff'] is not None else None,
                        table_data['status'],
                        check_time,
                        insert_time
                    )
                    batch_values.append(values)
            
            # Batch insert
            if batch_values:
                cursor.executemany(insert_sql, batch_values)
                doris_conn.commit()
                insert_count = len(batch_values)
                print(f"[成功] 已批量保存 {insert_count} 条记录到 {database}.{table}")
            else:
                print(f"[警告] 没有数据需要保存")
            
            cursor.close()
        except Exception as e:
            print(f"[错误] 保存数据到Doris失败: {str(e)}")
            import traceback
            traceback.print_exc()
            if doris_conn:
                doris_conn.rollback()
    
    @staticmethod
    def print_console_report(all_results: List[Dict]):
        """
        Print comparison results to console.
        
        Args:
            all_results: List of comparison result dictionaries
        """
        print(f"\n{'='*60}")
        print(f"[报告] 数据量比对报告")
        print(f"{'='*60}")
        
        for result in all_results:
            if not result:
                continue
            
            print(f"\n【库: {result['database']} (Schema: {result['schema']})】")
            print(f"比对时间点: {result['time_point']}")
            print(f"总表数: {result['summary']['total_tables']}")
            print(f"已采集表: {result['summary']['collected_tables']}个")
            print(f"未采集表: {result['summary']['not_collected_tables']}个")
            
            # 显示未采集的表
            not_collected = [t['pg_table'] for t in result['tables'] if not t['collected']]
            if not_collected:
                print(f"  未采集表列表: {', '.join(not_collected)}")
            
            print(f"数据量一致: {result['summary']['consistent_tables']}个")
            print(f"数据量差异: {result['summary']['diff_tables']}个")
            
            # 显示差异表
            diff_tables = [t for t in result['tables'] if t['status'] == '差异']
            if diff_tables:
                print(f"  差异表详情:")
                for t in diff_tables:
                    print(f"    - {t['pg_table']}: PG={t['pg_count']}, Doris={t['doris_count']}, 差异={t['diff']}")
            
            if result['summary']['error_tables'] > 0:
                print(f"统计失败: {result['summary']['error_tables']}个")
    
    @staticmethod
    def generate_csv_report(all_results: List[Dict], output_file: str):
        """
        Generate CSV report file.
        
        Args:
            all_results: List of comparison result dictionaries
            output_file: Output CSV file path
        """
        try:
            with open(output_file, 'w', newline='', encoding='utf-8-sig') as f:
                writer = csv.writer(f)
                # 表头
                writer.writerow([
                    '库名', 'Schema', 'PG表名', 'Doris库名', 'Doris表名', 
                    '是否采集', 'PG数据量', 'Doris数据量', '差异', '状态'
                ])
                
                # 数据行
                for result in all_results:
                    if not result:
                        continue
                    
                    for table in result['tables']:
                        writer.writerow([
                            result['database'],
                            result['schema'],
                            table['pg_table'],
                            table['doris_database'],
                            table['doris_table'],
                            '是' if table['collected'] else '否',
                            table['pg_count'] if table['pg_count'] is not None else '-',
                            table['doris_count'] if table['doris_count'] is not None else '-',
                            table['diff'] if table['diff'] is not None else '-',
                            table['status']
                        ])
            
            print(f"\n[成功] CSV报告已生成: {output_file}")
        except Exception as e:
            print(f"[错误] 生成CSV报告失败: {str(e)}")


def load_config(config_file: str) -> Dict:
    """
    Load configuration from JSON file.
    
    Args:
        config_file: Path to configuration file
        
    Returns:
        Configuration dictionary
        
    Raises:
        SystemExit: If configuration file cannot be loaded
    """
    try:
        with open(config_file, 'r', encoding='utf-8') as f:
            config = json.load(f)
        return config
    except Exception as e:
        print(f"[错误] 加载配置文件失败: {str(e)}")
        sys.exit(1)


def main():
    """
    Main entry point for the lite data compare tool.
    
    Parses command line arguments, loads configuration, performs data comparison,
    and generates reports.
    """
    parser = argparse.ArgumentParser(description='数据量比对工具 - PostgreSQL vs Doris')
    parser.add_argument('--config', '-c', required=True, help='配置文件路径')
    parser.add_argument('--time-point', '-t', required=True, help='比对时间点 (格式: YYYY-MM-DD HH:MM:SS)')
    parser.add_argument('--time-column', default='update_time', help='时间字段名 (默认: update_time)')
    parser.add_argument('--output', '-o', default='report.csv', help='输出CSV文件路径 (默认: report.csv)')
    parser.add_argument('--save-to-doris', action='store_true', help='是否保存结果到Doris表')
    
    args = parser.parse_args()
    
    # 加载配置
    config = load_config(args.config)
    
    # 验证配置
    if 'postgresql' not in config or 'doris' not in config:
        print("[错误] 配置文件格式错误: 缺少postgresql或doris配置")
        sys.exit(1)
    
    pg_config = config['postgresql']
    doris_config = config['doris']
    
    if 'databases' not in pg_config or not pg_config['databases']:
        print("[错误] 配置文件错误: 未指定PostgreSQL数据库列表")
        sys.exit(1)
    
    # 获取默认schema配置，默认为T001
    default_schema = pg_config.get('schema', 'T001')
    
    # 获取schema映射配置，支持不同数据库使用不同schema
    schema_mapping = pg_config.get('schema_mapping', {})
    
    # 获取数据库映射配置
    database_mapping = pg_config.get('database_mapping', {})
    
    # 创建比对器
    comparator = DataComparator(args.time_point, args.time_column)
    
    # 比对所有数据库
    all_results = []
    for pg_database in pg_config['databases']:
        # 根据数据库名获取对应的schema，如果没有配置则使用默认schema
        pg_schema = schema_mapping.get(pg_database, default_schema)
        result = comparator.compare_database(pg_config, doris_config, pg_database, pg_schema, database_mapping)
        if result:
            all_results.append(result)
    
    # 生成报告
    if all_results:
        ReportGenerator.print_console_report(all_results)
        ReportGenerator.generate_csv_report(all_results, args.output)
        
        # 如果指定保存到Doris，则保存数据
        if args.save_to_doris:
            if 'result_table' not in config:
                print("[错误] 配置文件中缺少result_table配置")
            else:
                result_table_config = config['result_table']
                result_database = result_table_config.get('database', 'lite_data_compare')
                result_table = result_table_config.get('table', 'data_compare_result')
                
                # 重新连接Doris（用于写入结果）
                result_doris_conn = DatabaseConnector.connect_doris(
                    host=doris_config['host'],
                    port=doris_config['port'],
                    user=doris_config['user'],
                    password=doris_config['password']
                )
                if result_doris_conn:
                    ReportGenerator.save_to_doris(
                        all_results, 
                        result_doris_conn, 
                        result_database, 
                        result_table, 
                        args.time_point
                    )
                    result_doris_conn.close()
    else:
        print("[错误] 未完成任何比对，请检查配置和连接")


if __name__ == '__main__':
    main()

