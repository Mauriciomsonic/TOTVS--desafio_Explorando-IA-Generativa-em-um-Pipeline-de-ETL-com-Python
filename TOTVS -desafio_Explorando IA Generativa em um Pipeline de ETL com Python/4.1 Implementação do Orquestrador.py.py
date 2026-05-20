"""
Orquestrador Principal do Pipeline ETL
Coordena as três fases: Extração, Transformação e Carregamento
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Any
import logging

# Configuração de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger('ETL.Orchestrator')


@dataclass
class ETLPipelineResult:
    """Resultado consolidado da execução do pipeline."""
    pipeline_id: str
    start_time: datetime
    end_time: datetime
    total_duration_seconds: float
    extraction_metadata: Dict[str, Any]
    transformation_metrics: Dict[str, Any]
    load_results: Dict[str, Dict[str, Any]]
    overall_status: str
    synthetic_data_used: bool
    records_processed: int
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "pipeline_id": self.pipeline_id,
            "start_time": self.start_time.isoformat(),
            "end_time": self.end_time.isoformat(),
            "total_duration_seconds": round(self.total_duration_seconds, 2),
            "extraction": self.extraction_metadata,
            "transformation": self.transformation_metrics,
            "loading": self.load_results,
            "overall_status": self.overall_status,
            "synthetic_data_used": self.synthetic_data_used,
            "records_processed": self.records_processed
        }


class ETLOrchestrator:
    """
    Orquestrador do Pipeline ETL.
    
    Coordena a execução sequencial das três fases:
    1. Extração (com fallback automático)
    2. Transformação (com validação e enriquecimento)
    3. Carregamento (com garantia de integridade)
    """
    
    def __init__(
        self,
        api_url: str = "https://api.example.com/v1",
        db_path: str = "etl_database.db",
        output_dir: str = "./output"
    ):
        self.api_url = api_url
        self.db_path = db_path
        self.output_dir = output_dir
        self.pipeline_id = f"ETL_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        logger.info("=" * 70)
        logger.info(f"ETL ORCHESTRATOR INICIALIZADO | Pipeline ID: {self.pipeline_id}")
        logger.info("=" * 70)
    
    def run(self, record_count: int = 50) -> ETLPipelineResult:
        """
        Executa o pipeline ETL completo.
        
        Args:
            record_count: Número de registros a processar
            
        Returns:
            Resultado consolidado da execução
        """
        start_time = datetime.now()
        
        logger.info(f"Iniciando Pipeline ETL | Records: {record_count}")
        logger.info("-" * 70)
        
        try:
            # ═══════════════════════════════════════════════════════════════
            # FASE 1: EXTRAÇÃO
            # ═══════════════════════════════════════════════════════════════
            logger.info("FASE 1: EXTRAÇÃO")
            logger.info("-" * 70)
            
            extractor = DataExtractor(
                api_base_url=self.api_url,
                max_retries=3,
                timeout_seconds=5
            )
            
            users, extraction_metadata = extractor.extract(record_count)
            
            logger.info(f"Extração concluída | {len(users)} registros | Fonte: {extraction_metadata.source_type.value}")
            logger.info("-" * 70)
            
            # ═══════════════════════════════════════════════════════════════
            # FASE 2: TRANSFORMAÇÃO
            # ═══════════════════════════════════════════════════════════════
            logger.info("FASE 2: TRANSFORMAÇÃO")
            logger.info("-" * 70)
            
            transformer = DataTransformer(strict_mode=False)
            
            transformed_users, transformation_metrics = transformer.transform(
                users, 
                extraction_metadata
            )
            
            logger.info(f"Transformação concluída | {len(transformed_users)} registros válidos")
            logger.info("-" * 70)
            
            # ═══════════════════════════════════════════════════════════════
            # FASE 3: CARREGAMENTO
            # ═══════════════════════════════════════════════════════════════
            logger.info("FASE 3: CARREGAMENTO")
            logger.info("-" * 70)
            
            loader = DataLoader(
                db_path=self.db_path,
                output_dir=self.output_dir,
                batch_size=100
            )
            
            load_results = loader.load(
                transformed_users,
                transformation_metrics,
                strategy=LoadStrategy.UPSERT
            )
            
            logger.info("Carregamento concluído")
            logger.info("-" * 70)
            
            # ═══════════════════════════════════════════════════════════════
            # CONSOLIDAÇÃO DO RESULTADO
            # ═══════════════════════════════════════════════════════════════
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            
            # Determinar status geral
            all_loads_success = all(
                r.status == LoadStatus.SUCCESS 
                for r in load_results.values()
            )
            
            overall_status = "SUCCESS" if all_loads_success else "PARTIAL_SUCCESS"
            
            result = ETLPipelineResult(
                pipeline_id=self.pipeline_id,
                start_time=start_time,
                end_time=end_time,
                total_duration_seconds=duration,
                extraction_metadata=extraction_metadata.to_dict(),
                transformation_metrics=transformation_metrics.to_dict(),
                load_results={k: v.to_dict() for k, v in load_results.items()},
                overall_status=overall_status,
                synthetic_data_used=extraction_metadata.source_type != DataSourceType.API_REAL,
                records_processed=len(transformed_users)
            )
            
            self._print_summary(result)
            
            return result
            
        except Exception as e:
            logger.error(f"ERRO CRÍTICO NO PIPELINE: {e}")
            raise
    
    def _print_summary(self, result: ETLPipelineResult) -> None:
        """Imprime resumo da execução."""
        logger.info("=" * 70)
        logger.info("RESUMO DA EXECUÇÃO DO PIPELINE ETL")
        logger.info("=" * 70)
        logger.info(f"Pipeline ID:        {result.pipeline_id}")
        logger.info(f"Status:             {result.overall_status}")
        logger.info(f"Duração Total:      {result.total_duration_seconds:.2f} segundos")
        logger.info(f"Registros:          {result.records_processed}")
        logger.info(f"Dados Sintéticos:   {'SIM' if result.synthetic_data_used else 'NÃO'}")
        logger.info("-" * 70)
        logger.info("Destinos de Carga:")
        for dest, res in result.load_results.items():
            status_icon = "✓" if res["status"] == "SUCCESS" else "✗"
            logger.info(f"  {status_icon} {dest}: {res['status']} ({res['total_processed']} registros)")
        logger.info("=" * 70)


# ═══════════════════════════════════════════════════════════════════════════════
# EXECUÇÃO DO PIPELINE
# ═══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    # Instanciar e executar o pipeline
    orchestrator = ETLOrchestrator(
        api_url="https://api.example.com/v1/users",
        db_path="./output/etl_users.db",
        output_dir="./output"
    )
    
    # Executar com 50 registros
    result = orchestrator.run(record_count=50)
    
    # Exportar resultado final
    import json
    with open("./output/pipeline_result.json", "w", encoding="utf-8") as f:
        json.dump(result.to_dict(), f, ensure_ascii=False, indent=2)
    
    print("\n✓ Pipeline ETL executado com sucesso!")
    print(f"  Resultados salvos em: ./output/")
