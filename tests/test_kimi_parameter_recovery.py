"""Kimi uses the gateway default temperature; reasoning_effort gets one bounded retry."""
import json

import httpx
import pytest

from sovereign_hall.services.llm_client import LLMClient


def make_client(transport,model='kimi-k3.1-pro'):
    client=object.__new__(LLMClient)
    client.model=model
    client.base_url='https://gateway.test/v1'
    client.api_key='fixture'
    client.model_uuid=None
    client.structured_output_reasoning_effort='none'
    client.structured_output_use_response_format=False
    client._http_client=transport
    return client


OK={'choices':[{'message':{'content':'{"action":"hold"}'},'finish_reason':'stop'}],
    'usage':dict(prompt_tokens=30,completion_tokens=10,total_tokens=40)}


@pytest.mark.asyncio
@pytest.mark.parametrize('model,sent',[('kimi-k3.1-pro',False),('Kimi-K3',False),('other-model',True)])
@pytest.mark.parametrize('array',[False,True])
async def test_kimi_omits_temperature_other_models_keep_it(model,sent,array):
    calls=[]
    def handler(request):
        calls.append(json.loads(request.content))
        return httpx.Response(200,json=OK)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as wire:
        content,usage=await make_client(wire,model)._openai_chat(
            [{'role':'user','content':'same evidence'}],.2,1000,json_output=True,json_array_output=array)
    assert len(calls)==1 and content=='{"action":"hold"}'
    assert ('temperature' in calls[0])==sent
    assert calls[0]['reasoning_effort']=='none'
    assert 'parameter_recovery' not in usage


@pytest.mark.asyncio
async def test_kimi_stream_omits_temperature():
    calls=[]
    def handler(request):
        calls.append(json.loads(request.content))
        body=('data: '+json.dumps({'choices':[{'delta':{'content':'ok'},'finish_reason':'stop'}]})
              +'\n\ndata: [DONE]\n\n')
        return httpx.Response(200,text=body)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as wire:
        content,_=await make_client(wire)._openai_chat([{'role':'user','content':'q'}],.7,100)
    assert content=='ok' and 'temperature' not in calls[0]


@pytest.mark.asyncio
@pytest.mark.parametrize('status,message',[
    (400,'status_code=400, invalid temperature: only 0.6 is allowed for this model (request id: fixture)'),
    (429,'rate limited'),
])
async def test_other_errors_are_not_retried(status,message):
    calls=[]
    def handler(request):
        calls.append(request)
        return httpx.Response(status,json={'error':{'type':'invalid_request_error','message':message}})
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as wire:
        with pytest.raises(httpx.HTTPStatusError):
            await make_client(wire)._openai_chat([],.2,100,json_output=True)
    assert len(calls)==1


@pytest.mark.asyncio
async def test_truncated_success_is_not_resampled():
    calls=[]
    def handler(request):
        calls.append(request)
        return httpx.Response(200,json={'choices':[{'message':{'content':'','reasoning_content':'analysis only'},'finish_reason':'length'}]})
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as wire:
        content,_=await make_client(wire)._openai_chat([],.2,100,json_output=True)
    assert len(calls)==1
    assert content.startswith('[committee_task_absent]')


EFFORT_MESSAGE=("status_code=400, Invalid value for reasoning_effort: 'none'. "
                "Supported values are: 'low', 'high', and 'max'. (request id: fixture)")


@pytest.mark.asyncio
@pytest.mark.parametrize('error',[{'code':'invalid_value','message':EFFORT_MESSAGE},{'message':EFFORT_MESSAGE}])
async def test_rejected_reasoning_effort_retries_once_with_lowest_supported_value(error):
    calls=[]
    def handler(request):
        calls.append(json.loads(request.content))
        if len(calls)==1:return httpx.Response(400,json={'error':error})
        return httpx.Response(200,json=OK)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as wire:
        content,usage=await make_client(wire)._openai_chat([{'role':'user','content':'same'}],.2,1000,json_output=True)
    assert content=='{"action":"hold"}'
    first=dict(calls[0]);first['reasoning_effort']='low'
    assert calls[1]==first
    assert usage['parameter_recovery']['parameter']=='reasoning_effort'
    assert usage['parameter_recovery']['additional_http_requests']==1


@pytest.mark.asyncio
async def test_repeated_reasoning_effort_rejection_does_not_loop():
    calls=[]
    def handler(request):
        calls.append(json.loads(request.content))
        return httpx.Response(400,json={'error':{'message':EFFORT_MESSAGE.replace("'none'",f"'{calls[-1]['reasoning_effort']}'")}})
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as wire:
        with pytest.raises(httpx.HTTPStatusError):
            await make_client(wire)._openai_chat([],.2,100,json_output=True)
    assert [c['reasoning_effort'] for c in calls]==['none','low']


@pytest.mark.asyncio
@pytest.mark.parametrize('model,message',[('other-model',EFFORT_MESSAGE),
    ('kimi-k3.1-pro',EFFORT_MESSAGE.replace("'none'","'high'")),
    ('kimi-k3.1-pro',"Invalid value for reasoning_effort: 'none'. Supported values are: 'max'.")])
async def test_reasoning_effort_is_not_guessed(model,message):
    calls=[]
    def handler(request):
        calls.append(request)
        return httpx.Response(400,json={'error':{'message':message}})
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as wire:
        with pytest.raises(httpx.HTTPStatusError):
            await make_client(wire,model)._openai_chat([],.2,100,json_output=True)
    assert len(calls)==1


ACCESS_DENIED={'error':{'code':'access_denied','message':'您的 IP 不在令牌允许访问的列表中 (request id: fixture)','type':'cdp_api_error'}}


@pytest.mark.asyncio
@pytest.mark.parametrize('rejections,succeeds',[(1,True),(3,True),(4,False)])
async def test_gateway_ip_rejection_is_retried_a_bounded_number_of_times(monkeypatch,rejections,succeeds):
    monkeypatch.setattr(LLMClient,'GATEWAY_ACCESS_RETRY_DELAYS',(0,0,0))
    calls=[]
    def handler(request):
        calls.append(json.loads(request.content))
        if len(calls)<=rejections:return httpx.Response(403,json=ACCESS_DENIED)
        return httpx.Response(200,json={'choices':[{'message':{'content':'{}'},'finish_reason':'stop'}]})
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as wire:
        client=make_client(wire)
        call=lambda:client._openai_chat([{'role':'user','content':'same'}],.2,100,json_output=True)
        if succeeds:
            content,_=await client._retry_gateway_access_rejection(call)
            assert content=='{}'
        else:
            with pytest.raises(httpx.HTTPStatusError):
                await client._retry_gateway_access_rejection(call)
    assert len(calls)==min(rejections+1,4)
    assert all(c==calls[0] for c in calls)


@pytest.mark.asyncio
@pytest.mark.parametrize('status,body',[(403,{'error':{'code':'forbidden','message':'no'}}),(401,ACCESS_DENIED),(400,ACCESS_DENIED)])
async def test_other_rejections_are_not_retried_by_gateway_access_policy(monkeypatch,status,body):
    monkeypatch.setattr(LLMClient,'GATEWAY_ACCESS_RETRY_DELAYS',(0,0,0))
    calls=[]
    def handler(request):
        calls.append(request)
        return httpx.Response(status,json=body)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as wire:
        client=make_client(wire)
        with pytest.raises(httpx.HTTPStatusError):
            await client._retry_gateway_access_rejection(lambda:client._openai_chat([],.2,100,json_output=True))
    assert len(calls)==1
