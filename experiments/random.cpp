#include <random>
#include <iostream>

using namespace std;

int main(void){
    std::mt19937 gen(std::random_device{}());
    std::uniform_int_distribution<> distrib(1, 6);

    for (int i = 0; i < 10; i++){
        cout<<distrib(gen)<<" ";
    }
    cout<<endl;
}
