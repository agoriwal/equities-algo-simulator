#include "engine/order_engine.hpp"
#include <iostream>

int main()
{
  eq::OrderEngine engine;
  std::cout << "Equities Algo Engine initialized. Open orders: "
            << engine.open_order_count() << "\n";
  return 0;
}
