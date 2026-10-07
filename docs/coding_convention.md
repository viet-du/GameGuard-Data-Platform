# GameGuard Data Platform — Coding Convention

## Python Conventions

### File & Module Names
- **Files**: `snake_case.py`
- **Packages**: `snake_case/`
- **Private modules**: `_<name>.py`

### Naming
| Type | Convention | Example |
|---|---|---|
| Variables | `snake_case` | `player_id`, `event_count` |
| Functions | `snake_case` | `get_player_stats()` |
| Classes | `PascalCase` | `GameEventV2`, `RiskScorer` |
| Constants | `UPPER_SNAKE` | `MAX_PAYLOAD_SIZE`, `KAFKA_TOPIC` |
| Enums | `PascalCase` + values `UPPER` | `ReviewStatus.DETECTED` |
| Config | `snake_case` | `kafka_bootstrap_servers` |

### Docstrings
Every module, class, and function must have a docstring.

**Module docstring**:
```python
"""
Module name — brief description.

Extended description of purpose and architecture.
"""
```

**Class docstring**:
```python
class DataClass:
    """
    Brief description of the class.
    
    Extended description of behavior and usage.
    
    Attributes:
        attr1: Description
        attr2: Description
    """
```

**Function docstring**:
```python
def function_name(arg1: str, arg2: int) -> dict[str, Any]:
    """
    Brief description of what the function does.
    
    Args:
        arg1: Description of arg1
        arg2: Description of arg2
    
    Returns:
        Description of return value
    
    Raises:
        ValueError: When this condition occurs
    """
```

### Type Hints
All function signatures must use type hints:
```python
def process_event(event: dict[str, Any], config: Config) -> EventResult:
```

### Imports
Order imports:
1. Standard library
2. Third-party
3. Internal project
4. Relative imports

```python
# Standard library
from datetime import datetime
from typing import Optional

# Third-party
from pydantic import BaseModel

# Internal
from gameguard_common.config import get_settings
from app.core.kafka_producer import get_producer
```

## Data Conventions

### Database
- **Tables**: `snake_case`
- **Columns**: `snake_case`
- **Primary keys**: `table_name_id` or `table_name__id` (composite)
- **Timestamps**: `_at` suffix (e.g., `created_at`, `updated_at`)

### API Endpoints
- **URL**: `kebab-case` plural nouns
- **Methods**: REST conventions (GET, POST, PATCH, DELETE)
- **IDs in URL**: path parameters

### Environment Variables
- **Prefix**: Service-specific prefix
- **Format**: `UPPER_SNAKE_CASE`
- **Example**: `KAFKA_BOOTSTRAP_SERVERS`, `POSTGRES_PORT`

## Testing Conventions

### Test File Naming
`test_<module_name>.py`

### Test Class Naming
`Test<ClassName>` or `Test<FunctionName>`

### Test Functions
```python
def test_valid_event_parses(self):
    """A valid event should parse without errors."""
    event = GameEventV2(...)
    assert event.event_id == "evt_001"
```

## Git Conventions

### Branch Naming
`type/description-kebab-case`
- `feat/event-collector-api`
- `fix/kafka-reconnect`
- `docs/api-reference`

### Commit Messages
`[type]: [short description]`
- `[feat]`: New feature
- `[fix]`: Bug fix
- `[docs]`: Documentation
- `[refactor]`: Code refactoring
- `[test]`: Tests
- `[chore]`: Maintenance

## File Structure
```
service/
├── __init__.py
├── main.py              # Entry point
├── api/                 # API routes
│   ├── __init__.py
│   └── routes.py
├── core/                # Core logic
│   ├── __init__.py
│   ├── config.py
│   └── kafka.py
├── models/              # Data models
│   ├── __init__.py
│   └── schemas.py
└── tests/              # Tests
    ├── __init__.py
    └── test_*.py
```
