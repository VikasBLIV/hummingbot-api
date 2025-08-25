"""
XTrading-specific API endpoints for Trading Hub integration
Provides endpoints that directly use XTrading APIs and smart contracts
"""

from typing import Dict, List, Optional, Any
from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel

from services.xtrading_service import xtrading_service

router = APIRouter(tags=["XTrading"], prefix="/xtrading")


class XTradingBalanceRequest(BaseModel):
    connector_name: str
    account_name: Optional[str] = None


class XTradingPositionRequest(BaseModel):
    connector_name: str
    account_name: Optional[str] = None


class XTradingOrdersRequest(BaseModel):
    connector_name: str
    account_name: Optional[str] = None
    limit: Optional[int] = 100


class XTradingMarketOrderRequest(BaseModel):
    connector_name: str
    trading_pair: str
    side: str  # "BUY" or "SELL"
    amount: float
    account_name: Optional[str] = None


class XTradingLimitOrderRequest(BaseModel):
    connector_name: str
    trading_pair: str
    side: str  # "BUY" or "SELL"
    amount: float
    price: float
    account_name: Optional[str] = None


@router.post("/debug/connector")
async def debug_xtrading_connector(request: XTradingBalanceRequest) -> Dict[str, Any]:
    """Debug XTrading connector attributes"""
    try:
        connector = await xtrading_service.get_authenticated_connector(request.connector_name)
        if not connector:
            return {"error": "No authenticated connector found"}
        
        # Get all connector attributes
        attributes = {}
        for attr in dir(connector):
            if not attr.startswith('__'):
                try:
                    value = getattr(connector, attr, None)
                    if isinstance(value, (str, int, float, bool)) and len(str(value)) < 100:
                        attributes[attr] = str(value)
                    elif value is not None:
                        attributes[attr] = str(type(value).__name__)
                except:
                    attributes[attr] = "ERROR_GETTING_VALUE"
        
        return {
            "connector_type": str(type(connector).__name__),
            "attributes": attributes
        }
    except Exception as e:
        return {"error": str(e)}


@router.post("/balances")
async def get_xtrading_balances(request: XTradingBalanceRequest) -> Dict[str, Any]:
    """Get XTrading account balances using APIs and smart contracts"""
    try:
        balances = await xtrading_service.get_account_balances(
            request.connector_name, 
            request.account_name
        )
        return balances
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error getting XTrading balances: {str(e)}")


@router.post("/positions")
async def get_xtrading_positions(request: XTradingPositionRequest) -> List[Dict[str, Any]]:
    """Get XTrading account positions using APIs and smart contracts"""
    try:
        positions = await xtrading_service.get_account_positions(
            request.connector_name,
            request.account_name
        )
        return positions
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error getting XTrading positions: {str(e)}")


@router.post("/orders/active")
async def get_xtrading_active_orders(request: XTradingOrdersRequest) -> List[Dict[str, Any]]:
    """Get XTrading active orders using APIs"""
    try:
        orders = await xtrading_service.get_active_orders(
            request.connector_name,
            request.account_name
        )
        return orders
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error getting XTrading active orders: {str(e)}")


@router.post("/orders/history")
async def get_xtrading_order_history(request: XTradingOrdersRequest) -> List[Dict[str, Any]]:
    """Get XTrading order history"""
    try:
        orders = await xtrading_service.get_order_history(
            request.connector_name,
            request.account_name,
            request.limit
        )
        return orders
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error getting XTrading order history: {str(e)}")


@router.post("/orders/market")
async def place_xtrading_market_order(request: XTradingMarketOrderRequest) -> Dict[str, Any]:
    """Place XTrading market order"""
    try:
        result = await xtrading_service.place_market_order(
            request.connector_name,
            request.trading_pair,
            request.side,
            request.amount,
            request.account_name
        )
        return result
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error placing XTrading market order: {str(e)}")


@router.post("/orders/limit")
async def place_xtrading_limit_order(request: XTradingLimitOrderRequest) -> Dict[str, Any]:
    """Place XTrading limit order"""
    try:
        result = await xtrading_service.place_limit_order(
            request.connector_name,
            request.trading_pair,
            request.side,
            request.amount,
            request.price,
            request.account_name
        )
        return result
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error placing XTrading limit order: {str(e)}")