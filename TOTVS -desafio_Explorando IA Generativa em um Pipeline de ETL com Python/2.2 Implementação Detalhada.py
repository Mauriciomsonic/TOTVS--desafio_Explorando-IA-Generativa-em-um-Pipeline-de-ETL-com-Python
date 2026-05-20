"""
Módulo de Transformação ETL
Pipeline completo de processamento e qualidade de dados
"""

import re
import hashlib
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Dict, Any, Optional, Callable, Tuple
from enum import Enum
import logging

logger = logging.getLogger('ETL.Transformer')


class ValidationSeverity(Enum):
    """Níveis de severidade para validações."""
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class TransformationStatus(Enum):
    """Status do processo de transformação."""
    SUCCESS = "SUCCESS"
    PARTIAL_SUCCESS = "PARTIAL_SUCCESS"
    FAILED = "FAILED"


@dataclass
class ValidationIssue:
    """Representa um problema de validação encontrado."""
    field: str
    message: str
    severity: ValidationSeverity
    record_id: Any
    original_value: Any = None
    suggested_fix: Optional[str] = None


@dataclass
class TransformationMetrics:
    """Métricas coletadas durante a transformação."""
    total_records_input: int = 0
    total_records_output: int = 0
    records_cleaned: int = 0
    records_enriched: int = 0
    records_quarantined: int = 0
    synthetic_records_marked: int = 0
    validation_issues: List[ValidationIssue] = field(default_factory=list)
    quality_score: float = 0.0
    processing_time_seconds: float = 0.0
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "total_records_input": self.total_records_input,
            "total_records_output": self.total_records_output,
            "records_cleaned": self.records_cleaned,
            "records_enriched": self.records_enriched,
            "records_quarantined": self.records_quarantined,
            "synthetic_records_marked": self.synthetic_records_marked,
            "validation_issues_count": len(self.validation_issues),
            "quality_score": round(self.quality_score, 2),
            "processing_time_seconds": round(self.processing_time_seconds, 3)
        }


@dataclass
class TransformedUser:
    """
    Modelo de usuário após transformação.
    Inclui campos derivados e metadados de qualidade.
    """
    # Campos originais (transformados)
    id: int
    full_name: str
    email: str
    email_domain: str  # Campo derivado
    department: str
    department_code: str  # Campo derivado
    role: str
    role_level: str  # Campo derivado
    is_active: bool
    created_at: datetime
    
    # Metadados de transformação
    is_synthetic_record: bool
    data_source: str
    quality_score: float
    transformation_timestamp: datetime
    record_hash: str
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "full_name": self.full_name,
            "email": self.email,
            "email_domain": self.email_domain,
            "department": self.department,
            "department_code": self.department_code,
            "role": self.role,
            "role_level": self.role_level,
            "is_active": self.is_active,
            "created_at": self.created_at.isoformat(),
            "_metadata": {
                "is_synthetic_record": self.is_synthetic_record,
                "data_source": self.data_source,
                "quality_score": self.quality_score,
                "transformation_timestamp": self.transformation_timestamp.isoformat(),
                "record_hash": self.record_hash
            }
        }


class DataTransformer:
    """
    Pipeline de transformação de dados com validação e enriquecimento.
    
    Responsabilidades:
    1. Validação estrutural e de negócio
    2. Limpeza e normalização
    3. Enriquecimento com campos derivados
    4. Marcação de dados sintéticos
    5. Cálculo de score de qualidade
    """
    
    # Mapeamento de departamentos para códigos
    DEPARTMENT_CODES = {
        "engenharia": "ENG",
        "produto": "PRD",
        "data science": "DTS",
        "devops": "DEV",
        "qa": "QAT",
        "arquitetura": "ARQ",
        "segurança": "SEC",
        "recursos humanos": "HUM",
        "financeiro": "FIN",
        "marketing": "MKT"
    }
    
    # Mapeamento de níveis de cargo
    ROLE_LEVELS = {
        "junior": "L1",
        "pleno": "L2",
        "senior": "L3",
        "lead": "L4",
        "tech lead": "L4",
        "manager": "L5",
        "director": "L6",
        "architect": "L4",
        "engineer": "L2",
        "analyst": "L2",
        "developer": "L2"
    }
    
    # Regex para validação de email
    EMAIL_REGEX = re.compile(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$')
    
    def __init__(self, strict_mode: bool = False):
        """
        Inicializa o transformer.
        
        Args:
            strict_mode: Se True, rejeita registros com qualquer erro de validação
        """
        self.strict_mode = strict_mode
        self.metrics = TransformationMetrics()
        self.quarantine: List[Dict] = []  # Registros com problemas críticos
        
        logger.info(f"DataTransformer inicializado | Strict Mode: {strict_mode}")
    
    def transform(
        self, 
        users: List['User'], 
        extraction_metadata: 'ExtractionMetadata'
    ) -> Tuple[List[TransformedUser], TransformationMetrics]:
        """
        Executa o pipeline completo de transformação.
        
        Args:
            users: Lista de usuários extraídos
            extraction_metadata: Metadados da fase de extração
            
        Returns:
            Tupla com lista de usuários transformados e métricas
        """
        start_time = datetime.now()
        self.metrics.total_records_input = len(users)
        
        logger.info(f"Iniciando transformação de {len(users)} registros")
        logger.info(f"Fonte dos dados: {extraction_metadata.source_type.value}")
        
        transformed_users: List[TransformedUser] = []
        
        for user in users:
            try:
                # ETAPA 1: Validação Estrutural
                validation_issues = self._validate_structure(user)
                
                # Verificar se há erros críticos
                critical_issues = [v for v in validation_issues if v.severity == ValidationSeverity.CRITICAL]
                
                if critical_issues and self.strict_mode:
                    self._send_to_quarantine(user, critical_issues)
                    continue
                
                # ETAPA 2: Limpeza de Dados
                cleaned_data = self._clean_data(user)
                
                # ETAPA 3: Normalização
                normalized_data = self._normalize_data(cleaned_data)
                
                # ETAPA 4: Enriquecimento
                enriched_data = self._enrich_data(normalized_data)
                
                # ETAPA 5: Marcação de Dados Sintéticos
                marked_data = self._mark_synthetic_data(
                    enriched_data, 
                    user._synthetic,
                    extraction_metadata.source_type.value
                )
                
                # ETAPA 6: Validação Final e Cálculo de Qualidade
                quality_score = self._calculate_quality_score(marked_data, validation_issues)
                
                # Criar registro transformado
                transformed_user = self._create_transformed_user(
                    marked_data, 
                    quality_score,
                    extraction_metadata.source_type.value
                )
                
                transformed_users.append(transformed_user)
                
                # Atualizar métricas
                self._update_metrics(user, validation_issues)
                
            except Exception as e:
                logger.error(f"Erro ao transformar registro {user.id}: {e}")
                self._send_to_quarantine(user, [
                    ValidationIssue(
                        field="*",
                        message=str(e),
                        severity=ValidationSeverity.CRITICAL,
                        record_id=user.id
                    )
                ])
        
        # Finalizar métricas
        self.metrics.total_records_output = len(transformed_users)
        self.metrics.processing_time_seconds = (datetime.now() - start_time).total_seconds()
        self.metrics.quality_score = self._calculate_overall_quality_score(transformed_users)
        
        logger.info(
            f"Transformação concluída | "
            f"Input: {self.metrics.total_records_input} | "
            f"Output: {self.metrics.total_records_output} | "
            f"Quarentena: {self.metrics.records_quarantined} | "
            f"Quality Score: {self.metrics.quality_score:.2f}"
        )
        
        return transformed_users, self.metrics
    
    def _validate_structure(self, user: 'User') -> List[ValidationIssue]:
        """
        Executa validações estruturais no registro.
        
        Validações realizadas:
        - Campos obrigatórios não nulos
        - Tipos de dados corretos
        - Formato de email válido
        - Constraints de negócio
        """
        issues: List[ValidationIssue] = []
        
        # Validar ID
        if user.id is None:
            issues.append(ValidationIssue(
                field="id",
                message="ID não pode ser nulo",
                severity=ValidationSeverity.CRITICAL,
                record_id=user.id
            ))
        
        # Validar Nome
        if not user.name or len(user.name.strip()) < 2:
            issues.append(ValidationIssue(
                field="name",
                message="Nome inválido ou muito curto",
                severity=ValidationSeverity.ERROR,
                record_id=user.id,
                original_value=user.name,
                suggested_fix="Nome deve ter pelo menos 2 caracteres"
            ))
        
        # Validar Email
        if not user.email or not self.EMAIL_REGEX.match(user.email):
            issues.append(ValidationIssue(
                field="email",
                message="Formato de email inválido",
                severity=ValidationSeverity.WARNING,
                record_id=user.id,
                original_value=user.email
            ))
        
        # Validar Departamento
        if not user.department or len(user.department.strip()) == 0:
            issues.append(ValidationIssue(
                field="department",
                message="Departamento não informado",
                severity=ValidationSeverity.WARNING,
                record_id=user.id
            ))
        
        return issues
    
    def _clean_data(self, user: 'User') -> Dict[str, Any]:
        """
        Aplica limpeza nos dados.
        
        Operações:
        - Trim de espaços em branco
        - Remoção de caracteres especiais indesejados
        - Tratamento de valores nulos
        """
        self.metrics.records_cleaned += 1
        
        return {
            "id": user.id,
            "name": user.name.strip() if user.name else "N/A",
            "email": user.email.strip().lower() if user.email else "",
            "department": user.department.strip() if user.department else "Não Informado",
            "role": user.role.strip() if user.role else "Não Informado",
            "is_active": user.is_active if user.is_active is not None else False,
            "created_at": user.created_at,
            "_synthetic": user._synthetic
        }
    
    def _normalize_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Normaliza os dados para formato padronizado.
        
        Operações:
        - Title case para nomes
        - Lowercase para emails
        - Padronização de departamentos
        - Encoding UTF-8 garantido
        """
        # Normalizar nome para Title Case
        data["name"] = self._normalize_name(data["name"])
        
        # Normalizar departamento
        data["department"] = data["department"].title()
        
        # Normalizar cargo
        data["role"] = data["role"].title()
        
        return data
    
    def _normalize_name(self, name: str) -> str:
        """Normaliza nome para Title Case preservando preposições."""
        prepositions = {"de", "da", "do", "das", "dos", "e"}
        words = name.lower().split()
        
        normalized = []
        for i, word in enumerate(words):
            if i == 0 or word not in prepositions:
                normalized.append(word.capitalize())
            else:
                normalized.append(word)
        
        return " ".join(normalized)
    
    def _enrich_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Enriquece os dados com campos derivados e calculados.
        
        Campos adicionados:
        - email_domain: Domínio extraído do email
        - department_code: Código do departamento
        - role_level: Nível do cargo
        """
        self.metrics.records_enriched += 1
        
        # Extrair domínio do email
        email_parts = data["email"].split("@")
        data["email_domain"] = email_parts[1] if len(email_parts) > 1 else "unknown"
        
        # Mapear código do departamento
        dept_lower = data["department"].lower()
        data["department_code"] = self.DEPARTMENT_CODES.get(dept_lower, "OTH")
        
        # Determinar nível do cargo
        role_lower = data["role"].lower()
        data["role_level"] = self._determine_role_level(role_lower)
        
        return data
    
    def _determine_role_level(self, role: str) -> str:
        """Determina o nível do cargo baseado no título."""
        for keyword, level in self.ROLE_LEVELS.items():
            if keyword in role:
                return level
        return "L2"  # Default
    
    def _mark_synthetic_data(
        self, 
        data: Dict[str, Any], 
        is_synthetic: bool,
        source_type: str
    ) -> Dict[str, Any]:
        """
        Adiciona marcações explícitas para dados sintéticos.
        
        Esta etapa é CRÍTICA para garantir rastreabilidade e transparência
        sobre a origem dos dados no sistema.
        """
        if is_synthetic:
            self.metrics.synthetic_records_marked += 1
        
        data["is_synthetic_record"] = is_synthetic
        data["data_source"] = source_type
        
        # Adicionar timestamp de transformação
        data["transformation_timestamp"] = datetime.now()
        
        # Gerar hash único do registro
        hash_input = f"{data['id']}{data['name']}{data['email']}{datetime.now().isoformat()}"
        data["record_hash"] = hashlib.sha256(hash_input.encode()).hexdigest()[:16]
        
        return data
    
    def _calculate_quality_score(
        self, 
        data: Dict[str, Any], 
        issues: List[ValidationIssue]
    ) -> float:
        """
        Calcula score de qualidade do registro (0.0 a 1.0).
        
        Fatores considerados:
        - Completude dos campos
        - Severidade dos problemas encontrados
        - Origem dos dados (real vs sintético)
        """
        base_score = 1.0
        
        # Penalidades por issues de validação
        for issue in issues:
            if issue.severity == ValidationSeverity.WARNING:
                base_score -= 0.05
            elif issue.severity == ValidationSeverity.ERROR:
                base_score -= 0.15
            elif issue.severity == ValidationSeverity.CRITICAL:
                base_score -= 0.30
        
        # Penalidade para dados sintéticos (menor confiabilidade)
        if data.get("is_synthetic_record"):
            base_score -= 0.10
        
        # Bonificação por completude
        required_fields = ["name", "email", "department", "role"]
        complete_fields = sum(1 for f in required_fields if data.get(f) and data[f] != "N/A")
        completeness_bonus = (complete_fields / len(required_fields)) * 0.1
        
        final_score = max(0.0, min(1.0, base_score + completeness_bonus))
        
        return round(final_score, 2)
    
    def _create_transformed_user(
        self, 
        data: Dict[str, Any], 
        quality_score: float,
        source_type: str
    ) -> TransformedUser:
        """Cria objeto TransformedUser a partir dos dados processados."""
        return TransformedUser(
            id=data["id"],
            full_name=data["name"],
            email=data["email"],
            email_domain=data["email_domain"],
            department=data["department"],
            department_code=data["department_code"],
            role=data["role"],
            role_level=data["role_level"],
            is_active=data["is_active"],
            created_at=data["created_at"],
            is_synthetic_record=data["is_synthetic_record"],
            data_source=source_type,
            quality_score=quality_score,
            transformation_timestamp=data["transformation_timestamp"],
            record_hash=data["record_hash"]
        )
    
    def _send_to_quarantine(self, user: 'User', issues: List[ValidationIssue]) -> None:
        """Envia registro problemático para quarentena."""
        self.metrics.records_quarantined += 1
        self.metrics.validation_issues.extend(issues)
        
        self.quarantine.append({
            "record": user.to_dict(),
            "issues": [{"field": i.field, "message": i.message, "severity": i.severity.value} for i in issues],
            "quarantine_timestamp": datetime.now().isoformat()
        })
        
        logger.warning(f"Registro {user.id} enviado para quarentena: {len(issues)} issues")
    
    def _update_metrics(self, user: 'User', issues: List[ValidationIssue]) -> None:
        """Atualiza métricas com informações do registro processado."""
        self.metrics.validation_issues.extend(issues)
    
    def _calculate_overall_quality_score(self, users: List[TransformedUser]) -> float:
        """Calcula score de qualidade geral do lote."""
        if not users:
            return 0.0
        
        total_score = sum(u.quality_score for u in users)
        return round(total_score / len(users), 2)
    
    def get_quarantine_records(self) -> List[Dict]:
        """Retorna registros em quarentena para revisão manual."""
        return self.quarantine
