import { Component } from '@angular/core';
import { CommonModule } from '@angular/common';
import { MatGridListModule } from '@angular/material/grid-list';
import { MatButtonModule } from '@angular/material/button';
import { MatCardModule } from '@angular/material/card';

@Component({
  selector: 'app-calculator',
  standalone: true,
  imports: [
    CommonModule,
    MatGridListModule,
    MatButtonModule,
    MatCardModule
  ],
  templateUrl: './calculator.html',
  styleUrl: './calculator.css'
})
export class CalculatorComponent {
  displayValue: string = '';
  
  buttons: string[] = [
    '7', '8', '9', '/',
    '4', '5', '6', '*',
    '1', '2', '3', '-',
    'C', '0', '=', '+'
  ];

  private operators: string[] = ['+', '-', '*', '/'];

  onButtonClick(val: string): void {
    if (val === 'C') {
      this.displayValue = '';
      return;
    }

    if (val === '=') {
      if (this.displayValue.length > 0) {
        try {
          
          const result = eval(this.displayValue);
          this.displayValue = String(result);
        } catch (error) {
          this.displayValue = 'Virhe';
        }
      }
      return;
    }

    
    if (this.operators.includes(val)) {
      if (this.displayValue.length === 0) {
        return; 
      }
      const lastChar = this.displayValue.slice(-1);
      if (this.operators.includes(lastChar)) {
        
        this.displayValue = this.displayValue.slice(0, -1) + val;
        return;
      }
    }

    
    if (this.displayValue === 'Virhe') {
      this.displayValue = '';
    }

    this.displayValue += val;
  }
}