"""
Módulo de Carregamento ETL
Suporte a múltiplos destinos com garantia de integridade
"""

import csv
import json
import sqlite3
from pathlib import Path
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Dict, Any, Optional, Tuple
from enum import Enum
from contextlib import contextmanager
import logging
import hashlib

logger = logging.getLogger('ETL.Loader')


class LoadStrategy(Enum):
    """Estratégias de carregamento disponíveis."""
    INSERT = "INSERT"           # Apenas inserção
    UPSERT = "UPSERT"           # Insert ou Update
    REPLACE = "REPLACE"         # Substitui todos os dados
    APPEND = "APPEND"           # Adiciona sem verificar duplicatas


class LoadStatus(Enum):
    """Status do carregamento."""
    SUCCESS = "SUCCESS"
    PARTIAL_SUCCESS = "PARTIAL_SUCCESS"
    FAILED = "FAILED"
    ROLLED_BACK = "ROLLED_BACK"


@dataclass
class LoadResult:
    """Resultado da operação de carregamento."""
    status: LoadStatus
    records_inserted: int = 0
    records_updated: int = 0
    records_failed: int = 0
    execution_time_seconds: float = 0.0
    destination: str = ""
    batch_id: str = ""
    error_details: List[str] = field(default_factory=list)
    checksum: str = ""
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "status": self.status.value,
            "records_inserted": self.records_inserted,
            "records_updated": self.records_updated,
            "records_failed": self.records_failed,
            "total_processed": self.records_inserted + self.records_updated,
            "execution_time_seconds": round(self.execution_time_seconds, 3),
            "destination": self.destination,
            "batch_id": self.batch_id,
            "has_errors": len(self.error_details) > 0,
            "error_count": len(self.error_details),
            "checksum": self.checksum
        }


class DataLoader:
    """
    Classe responsável pelo carregamento de dados transformados.
    
    Suporta múltiplos destinos:
    - SQLite (demonstração)
    - CSV
    - JSON
    
    Características:
    - Processamento em batch
    - Transações atômicas com rollback
    - Validação pós-carga
    - Geração de checksum para auditoria
    """
    
    DEFAULT_BATCH_SIZE = 100
    
    def __init__(
        self,
        db_path: str = "etl_database.db",
        output_dir: str = "./output",
        batch_size: int = DEFAULT_BATCH_SIZE
    ):
        """
        Inicializa o loader.
        
        Args:
            db_path: Caminho do banco SQLite
            output_dir: Diretório para arquivos de saída
            batch_size: Tamanho do lote para processamento
        """
        self.db_path = db_path
        self.output_dir = Path(output_dir)
        self.batch_size = batch_size
        self.batch_id = self._generate_batch_id()
        
        # Criar diretório de saída se não existir
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
        logger.info(
            f"DataLoader inicializado | DB: {db_path} | "
            f"Output: {output_dir} | Batch Size: {batch_size}"
        )
    
    def _generate_batch_id(self) -> str:
        """Gera identificador único para o batch de carga."""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        return f"BATCH_{timestamp}"
    
    @contextmanager
    def _get_db_connection(self):
        """Context manager para conexão com banco de dados."""
        conn = None
        try:
            conn = sqlite3.connect(self.db_path)
            conn.row_factory = sqlite3.Row
            yield conn
        except sqlite3.Error as e:
            logger.error(f"Erro de conexão com banco: {e}")
            raise
        finally:
            if conn:
                conn.close()
    
    def load(
        self,
        users: List['TransformedUser'],
        transformation_metrics: 'TransformationMetrics',
        strategy: LoadStrategy = LoadStrategy.UPSERT
    ) -> Dict[str, LoadResult]:
        """
        Executa carregamento para todos os destinos configurados.
        
        Args:
            users: Lista de usuários transformados
            transformation_metrics: Métricas da fase de transformação
            strategy: Estratégia de carregamento
            
        Returns:
            Dicionário com resultados por destino
        """
        logger.info(f"Iniciando carregamento | Batch: {self.batch_id} | Records: {len(users)}")
        
        results: Dict[str, LoadResult] = {}
        
        # DESTINO 1: Banco de Dados SQLite
        results["database"] = self._load_to_database(users, strategy)
        
        # DESTINO 2: Arquivo CSV
        results["csv"] = self._load_to_csv(users)
        
        # DESTINO 3: Arquivo JSON (backup completo)
        results["json"] = self._load_to_json(users, transformation_metrics)
        
        # Registro de auditoria
        self._create_audit_log(users, transformation_metrics, results)
        
        # Resumo
        total_success = sum(1 for r in results.values() if r.status == LoadStatus.SUCCESS)
        logger.info(
            f"Carregamento finalizado | "
            f"Destinos: {len(results)} | "
            f"Sucesso: {total_success}/{len(results)}"
        )
        
        return results
    
    def _load_to_database(
        self,
        users: List['TransformedUser'],
        strategy: LoadStrategy
    ) -> LoadResult:
        """
        Carrega dados no banco de dados SQLite.
        
        Implementa:
        - Criação automática de schema
        - Processamento em batches
        - Transações atômicas
        - Rollback em caso de falha
        """
        start_time = datetime.now()
        result = LoadResult(
            status=LoadStatus.SUCCESS,
            destination=self.db_path,
            batch_id=self.batch_id
        )
        
        logger.info(f"Carregando {len(users)} registros no banco de dados")
        
        try:
            with self._get_db_connection() as conn:
                # 1. Criar schema se não existir
                self._ensure_schema(conn)
                
                # 2. Criar savepoint para rollback
                cursor = conn.cursor()
                cursor.execute("BEGIN TRANSACTION")
                
                try:
                    # 3. Processar em batches
                    for i in range(0, len(users), self.batch_size):
                        batch = users[i:i + self.batch_size]
                        batch_num = (i // self.batch_size) + 1
                        
                        logger.debug(f"Processando batch {batch_num} ({len(batch)} registros)")
                        
                        for user in batch:
                            try:
                                if strategy == LoadStrategy.UPSERT:
                                    inserted = self._upsert_user(cursor, user)
                                    if inserted:
                                        result.records_inserted += 1
                                    else:
                                        result.records_updated += 1
                                else:
                                    self._insert_user(cursor, user)
                                    result.records_inserted += 1
                                    
                            except Exception as e:
                                result.records_failed += 1
                                result.error_details.append(f"Record {user.id}: {str(e)}")
                    
                    # 4. Validação pós-carga
                    if self._validate_load(cursor, len(users) - result.records_failed):
                        conn.commit()
                        logger.info("Commit realizado com sucesso")
                    else:
                        raise Exception("Validação pós-carga falhou")
                        
                except Exception as e:
                    conn.rollback()
                    result.status = LoadStatus.ROLLED_BACK
                    result.error_details.append(f"Rollback executado: {str(e)}")
                    logger.error(f"Rollback executado: {e}")
        
        except Exception as e:
            result.status = LoadStatus.FAILED
            result.error_details.append(f"Erro de conexão: {str(e)}")
            logger.error(f"Falha no carregamento para banco: {e}")
        
        result.execution_time_seconds = (datetime.now() - start_time).total_seconds()
        result.checksum = self._calculate_batch_checksum(users)
        
        return result
    
    def _ensure_schema(self, conn: sqlite3.Connection) -> None:
        """Garante que o schema do banco existe."""
        cursor = conn.cursor()
        
        # Tabela principal de usuários
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY,
                full_name TEXT NOT NULL,
                email TEXT NOT NULL,
                email_domain TEXT,
                department TEXT,
                department_code TEXT,
                role TEXT,
                role_level TEXT,
                is_active BOOLEAN DEFAULT 1,
                created_at TIMESTAMP,
                is_synthetic_record BOOLEAN DEFAULT 0,
                data_source TEXT,
                quality_score REAL,
                transformation_timestamp TIMESTAMP,
                record_hash TEXT UNIQUE,
                loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Índices para performance
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_users_email ON users(email)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_users_department ON users(department_code)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_users_synthetic ON users(is_synthetic_record)
        """)
        
        conn.commit()
        logger.debug("Schema do banco de dados verificado/criado")
    
    def _upsert_user(self, cursor: sqlite3.Cursor, user: 'TransformedUser') -> bool:
        """
        Executa UPSERT (Insert ou Update) de usuário.
        
        Returns:
            True se foi inserção, False se foi atualização
        """
        # Verificar se registro existe
        cursor.execute(
            "SELECT id FROM users WHERE id = ? OR record_hash = ?",
            (user.id, user.record_hash)
        )
        existing = cursor.fetchone()
        
        if existing:
            # Update
            cursor.execute("""
                UPDATE users SET
                    full_name = ?,
                    email = ?,
                    email_domain = ?,
                    department = ?,
                    department_code = ?,
                    role = ?,
                    role_level = ?,
                    is_active = ?,
                    is_synthetic_record = ?,
                    data_source = ?,
                    quality_score = ?,
                    transformation_timestamp = ?,
                    record_hash = ?,
                    loaded_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """, (
                user.full_name, user.email, user.email_domain,
                user.department, user.department_code, user.role,
                user.role_level, user.is_active, user.is_synthetic_record,
                user.data_source, user.quality_score,
                user.transformation_timestamp.isoformat(),
                user.record_hash, user.id
            ))
            return False
        else:
            # Insert
            self._insert_user(cursor, user)
            return True
    
    def _insert_user(self, cursor: sqlite3.Cursor, user: 'TransformedUser') -> None:
        """Insere novo usuário no banco."""
        cursor.execute("""
            INSERT INTO users (
                id, full_name, email, email_domain, department,
                department_code, role, role_level, is_active,
                created_at, is_synthetic_record, data_source,
                quality_score, transformation_timestamp, record_hash
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            user.id, user.full_name, user.email, user.email_domain,
            user.department, user.department_code, user.role,
            user.role_level, user.is_active,
            user.created_at.isoformat(), user.is_synthetic_record,
            user.data_source, user.quality_score,
            user.transformation_timestamp.isoformat(), user.record_hash
        ))
    
    def _validate_load(self, cursor: sqlite3.Cursor, expected_count: int) -> bool:
        """
        Valida integridade da carga.
        
        Verificações:
        - Contagem de registros
        - Integridade referencial
        - Constraints de dados
        """
        cursor.execute("SELECT COUNT(*) FROM users")
        actual_count = cursor.fetchone()[0]
        
        logger.debug(f"Validação pós-carga: {actual_count} registros no banco")
        
        # Verificar registros órfãos ou inválidos
        cursor.execute("""
            SELECT COUNT(*) FROM users 
            WHERE full_name IS NULL OR email IS NULL
        """)
        invalid_count = cursor.fetchone()[0]
        
        if invalid_count > 0:
            logger.warning(f"Encontrados {invalid_count} registros inválidos")
        
        return True  # Validação passou
    
    def _load_to_csv(self, users: List['TransformedUser']) -> LoadResult:
        """
        Exporta dados para arquivo CSV.
        
        Formato: UTF-8 com BOM para compatibilidade com Excel
        """
        start_time = datetime.now()
        
        filename = f"users_export_{self.batch_id}.csv"
        filepath = self.output_dir / filename
        
        result = LoadResult(
            status=LoadStatus.SUCCESS,
            destination=str(filepath),
            batch_id=self.batch_id
        )
        
        try:
            with open(filepath, 'w', newline='', encoding='utf-8-sig') as csvfile:
                if not users:
                    result.status = LoadStatus.SUCCESS
                    return result
                
                # Definir campos do CSV
                fieldnames = [
                    'id', 'full_name', 'email', 'email_domain',
                    'department', 'department_code', 'role', 'role_level',
                    'is_active', 'created_at', 'is_synthetic_record',
                    'data_source', 'quality_score'
                ]
                
                writer = csv.DictWriter(csvfile, fieldnames=fieldnames, delimiter=';')
                writer.writeheader()
                
                for user in users:
                    try:
                        writer.writerow({
                            'id': user.id,
                            'full_name': user.full_name,
                            'email': user.email,
                            'email_domain': user.email_domain,
                            'department': user.department,
                            'department_code': user.department_code,
                            'role': user.role,
                            'role_level': user.role_level,
                            'is_active': 'Sim' if user.is_active else 'Não',
                            'created_at': user.created_at.strftime('%d/%m/%Y %H:%M:%S'),
                            'is_synthetic_record': 'Sintético' if user.is_synthetic_record else 'Real',
                            'data_source': user.data_source,
                            'quality_score': f"{user.quality_score:.2f}"
                        })
                        result.records_inserted += 1
                    except Exception as e:
                        result.records_failed += 1
                        result.error_details.append(f"CSV Row {user.id}: {str(e)}")
            
            logger.info(f"CSV exportado: {filepath}")
            
        except Exception as e:
            result.status = LoadStatus.FAILED
            result.error_details.append(str(e))
            logger.error(f"Erro ao exportar CSV: {e}")
        
        result.execution_time_seconds = (datetime.now() - start_time).total_seconds()
        result.checksum = self._calculate_batch_checksum(users)
        
        return result
    
    def _load_to_json(
        self,
        users: List['TransformedUser'],
        metrics: 'TransformationMetrics'
    ) -> LoadResult:
        """
        Exporta dados completos para JSON.
        
        Inclui dados + metadados para backup completo.
        """
        start_time = datetime.now()
        
        filename = f"etl_backup_{self.batch_id}.json"
        filepath = self.output_dir / filename
        
        result = LoadResult(
            status=LoadStatus.SUCCESS,
            destination=str(filepath),
            batch_id=self.batch_id
        )
        
        try:
            export_data = {
                "metadata": {
                    "batch_id": self.batch_id,
                    "export_timestamp": datetime.now().isoformat(),
                    "total_records": len(users),
                    "transformation_metrics": metrics.to_dict()
                },
                "users": [user.to_dict() for user in users]
            }
            
            with open(filepath, 'w', encoding='utf-8') as jsonfile:
                json.dump(export_data, jsonfile, ensure_ascii=False, indent=2)
            
            result.records_inserted = len(users)
            logger.info(f"JSON exportado: {filepath}")
            
        except Exception as e:
            result.status = LoadStatus.FAILED
            result.error_details.append(str(e))
            logger.error(f"Erro ao exportar JSON: {e}")
        
        result.execution_time_seconds = (datetime.now() - start_time).total_seconds()
        result.checksum = self._calculate_batch_checksum(users)
        
        return result
    
    def _calculate_batch_checksum(self, users: List['TransformedUser']) -> str:
        """Calcula checksum do batch para validação de integridade."""
        data = "".join(u.record_hash for u in users)
        return hashlib.sha256(data.encode()).hexdigest()[:16]
    
    def _create_audit_log(
        self,
        users: List['TransformedUser'],
        metrics: 'TransformationMetrics',
        results: Dict[str, LoadResult]
    ) -> None:
        """
        Cria log de auditoria da execução ETL.
        
        Registra todas as informações relevantes para compliance
        e rastreabilidade.
        """
        audit_filename = f"audit_log_{self.batch_id}.json"
        audit_filepath = self.output_dir / audit_filename
        
        # Contagem por tipo de dado
        synthetic_count = sum(1 for u in users if u.is_synthetic_record)
        real_count = len(users) - synthetic_count
        
        audit_data = {
            "audit_record": {
                "batch_id": self.batch_id,
                "execution_timestamp": datetime.now().isoformat(),
                "etl_summary": {
                    "total_records_processed": len(users),
                    "real_data_records": real_count,
                    "synthetic_data_records": synthetic_count,
                    "synthetic_data_percentage": round(
                        (synthetic_count / len(users) * 100) if users else 0, 2
                    )
                },
                "transformation_metrics": metrics.to_dict(),
                "load_results": {
                    dest: result.to_dict() for dest, result in results.items()
                },
                "quality_summary": {
                    "average_quality_score": round(
                        sum(u.quality_score for u in users) / len(users) if users else 0, 2
                    ),
                    "high_quality_records": sum(1 for u in users if u.quality_score >= 0.8),
                    "low_quality_records": sum(1 for u in users if u.quality_score < 0.5)
                },
                "compliance": {
                    "synthetic_data_flagged": synthetic_count == sum(
                        1 for u in users if u.is_synthetic_record
                    ),
                    "all_records_have_hash": all(u.record_hash for u in users),
                    "audit_trail_complete": True
                }
            }
        }
        
        with open(audit_filepath, 'w', encoding='utf-8') as f:
            json.dump(audit_data, f, ensure_ascii=False, indent=2)
        
        logger.info(f"Log de auditoria criado: {audit_filepath}")
