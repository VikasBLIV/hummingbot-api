from typing import Any, Dict

from hummingbot.client.config.config_helpers import ClientConfigAdapter
from pydantic import SecretStr


class HummingbotAPIConfigAdapter(ClientConfigAdapter):
    def _encrypt_secrets(self, conf_dict: Dict[str, Any]):
        from utils.security import BackendAPISecurity
        for attr, value in conf_dict.items():
            attr_type = self._hb_config.model_fields[attr].annotation
            if attr_type == SecretStr:
                clear_text_value = value.get_secret_value() if isinstance(value, SecretStr) else value
                conf_dict[attr] = BackendAPISecurity.secrets_manager.encrypt_secret_value(attr, clear_text_value)

    def _decrypt_secrets(self, conf_dict: Dict[str, Any]):
        from utils.security import BackendAPISecurity
        for attr, value in conf_dict.items():
            attr_type = self._hb_config.__fields__[attr].type_
            if attr_type == SecretStr:
                decrypted_value = BackendAPISecurity.secrets_manager.decrypt_secret_value(attr, value.get_secret_value())
                conf_dict[attr] = SecretStr(decrypted_value)

    def _decrypt_all_internal_secrets(self):
        from utils.security import BackendAPISecurity
        import logging
        logger = logging.getLogger(__name__)
        
        for traversal_item in self.traverse():
            if traversal_item.type_ == SecretStr:
                encrypted_value = traversal_item.value
                if isinstance(encrypted_value, SecretStr):
                    encrypted_value = encrypted_value.get_secret_value()
                decrypted_value = BackendAPISecurity.secrets_manager.decrypt_secret_value(traversal_item.attr, encrypted_value)
                parent_attributes = traversal_item.config_path.split(".")[:-1]
                config = self
                for parent_attribute in parent_attributes:
                    config = getattr(config, parent_attribute)
                
                # Safe setattr with error handling to avoid BaseModel.__setattr__ errors
                if hasattr(config, traversal_item.attr):
                    try:
                        setattr(config, traversal_item.attr, decrypted_value)
                        logger.debug(f"✅ Decrypted and set {traversal_item.attr}")
                    except Exception as e:
                        logger.warning(f"⚠️  Failed to set decrypted value for {traversal_item.attr}: {e}")
                        # Continue with other fields instead of failing completely
                        continue
                else:
                    logger.warning(f"⚠️  Attribute {traversal_item.attr} not found on config object")

    def decrypt_all_secure_data(self):
        from utils.security import BackendAPISecurity
        import logging
        logger = logging.getLogger(__name__)

        secure_config_items = (
            traversal_item
            for traversal_item in self.traverse()
            if traversal_item.client_field_data is not None and traversal_item.client_field_data.is_secure
        )
        for traversal_item in secure_config_items:
            value = traversal_item.value
            if isinstance(value, SecretStr):
                value = value.get_secret_value()
            if value == "" or BackendAPISecurity.secrets_manager is None:
                decrypted_value = value
            else:
                decrypted_value = BackendAPISecurity.secrets_manager.decrypt_secret_value(attr=traversal_item.attr, value=value)
            *intermediate_items, final_config_element = traversal_item.config_path.split(".")
            config_model = self
            if len(intermediate_items) > 0:
                for attr in intermediate_items:
                    config_model = config_model.__getattr__(attr)
            
            # Safe setattr with error handling to avoid BaseModel.__setattr__ errors
            if hasattr(config_model, final_config_element):
                try:
                    setattr(config_model, final_config_element, decrypted_value)
                    logger.debug(f"✅ Decrypted and set {final_config_element}")
                except Exception as e:
                    logger.warning(f"⚠️  Failed to set decrypted secure data for {final_config_element}: {e}")
                    # Continue with other fields instead of failing completely
                    continue
            else:
                logger.warning(f"⚠️  Config element {final_config_element} not found on config model")
