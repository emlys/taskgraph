from parsl.app.app import python_app


# Define this in a separate module to minimize the amount of module-level
# imports and other objects that get serialized along with the function.
def create_parsl_app(
        cache, executor_label,
        ignore_for_cache=[],
        parsl_resource_specification={}):
    print('create parsl app')
    @python_app(
        cache=cache,
        ignore_for_cache=ignore_for_cache,
        executors=[executor_label])
    def wrap_func(func, *args, inputs=[],
                  parsl_resource_specification=parsl_resource_specification,
                  **kwargs):
        kwargs = {
            k: v for k, v in kwargs.items() if k != '_taskgraph_task_info'}
        print('call func')
        return func(*args, **kwargs)

    return wrap_func
