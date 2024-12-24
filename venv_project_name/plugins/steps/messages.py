from airflow.providers.telegram.hooks.telegram import TelegramHook

def send_telegram_success_message(context):
    """Отправляет сообщение в Telegram при успешном выполнении DAG."""
    hook = TelegramHook(telegram_conn_id='test', 
                        token='7749060182:AAG4dmiRVzGwlRbxzfmbJP6GS8xd0ak_biI', 
                        chat_id='4649548407')
    dag_id = context['dag']
    run_id = context['run_id']
    message = f"DAG '{dag_id}' с run_id '{run_id}' успешно выполнен!"
    hook.send_message({'chat_id': hook.chat_id, 'text': message})


def send_telegram_failure_message(context):
    hook = TelegramHook(telegram_conn_id='test',
                        token='7749060182:AAG4dmiRVzGwlRbxzfmbJP6GS8xd0ak_biI',
                        chat_id='4649548407')
    dag = context['dag']
    run_id = context['run_id']
    task_instance_key_str = context.get('task_instance_key_str')
    
    # Формируем сообщение
    message = (f'Исполнение DAG {dag} с id={run_id} завершился с ошибкой в задаче {task_instance_key_str}')
    
    hook.send_message({'chat_id': '{4649548407}','text': message}) # отправление сообщени