#include <iostream>
using namespace std;

typedef void (*func_pt)(void *); //

void ttc(void *arg)
{
    int value = *(int*)arg;  // 正确的类型转换
    cout << value << endl;
}

int main()
{
    func_pt ppt=nullptr;
    ppt = ttc;
    
    int num = 22;
    ppt(&num);  // 传递地址而不是值
    
    return 0;
}